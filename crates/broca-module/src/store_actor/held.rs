//! Provider-held continuations rejoin their original batch; they never dispatch it again.

use super::*;
use crate::held_slots::{HeldIntake, HeldIntakeDecision};
use broca_core::clock::{sleep_until, SleepAwareInstant};
use broca_session_store::fold::operations::{Resolution, Run};
use tokio_util::sync::CancellationToken;

pub(super) fn has_saved_held_result(run: &Run) -> bool {
    run.open_batch.as_ref().is_some_and(|batch| {
        (0..batch.calls.len()).any(|position| batch.saved_held_result(position).is_some())
    })
}

pub(super) struct SavedHeldWake {
    readiness: Option<tokio::sync::watch::Receiver<u64>>,
    attempted: u64,
    in_flight: Option<usize>,
    /// When a saved answer that couldn't be taken is tried again. Counts the time that the computer
    /// sleeps: whatever stood in the way, such as a locked vault, can be over by then.
    retry_at: Option<SleepAwareInstant>,
    failed_attempts: u8,
    shutdown: Option<(CancellationToken, CancellationToken)>,
}

impl SavedHeldWake {
    pub(super) fn new(registry: Option<&crate::registry::RegistryHandle>) -> Self {
        Self {
            readiness: registry.map(crate::registry::RegistryHandle::restart_resume_changes),
            attempted: 0,
            in_flight: None,
            retry_at: None,
            failed_attempts: 0,
            shutdown: None,
        }
    }

    /// How many saved answers the parked run should be resumed for now. Thaw, fresh readiness or
    /// an expired retry delay can take a saved answer without a provider wake. Before the first
    /// readiness signal, admission stays parked.
    pub(super) fn due<B: SessionBackend + Send + Sync + 'static>(
        &mut self,
        actor: &StoreActor<B>,
    ) -> Option<usize> {
        if actor.freeze_keeps_run() {
            self.attempted = 0;
            self.clear_retry();
            return None;
        }
        if actor.stop_alls.hold_runs() {
            // As under a freeze: the answer is due again once runs may go on.
            self.attempted = 0;
            self.clear_retry();
            return None;
        }
        if actor.run.is_some() {
            return None;
        }
        let Some(pending) = actor.ready_saved_held_count() else {
            self.clear_retry();
            return None;
        };
        let generation = self
            .readiness
            .as_mut()
            .map_or(1, |changes| *changes.borrow_and_update());
        let retry_due = self
            .retry_at
            .is_some_and(|at| SleepAwareInstant::now() >= at);
        if generation == 0 || (self.attempted == generation && !retry_due) {
            return None;
        }
        self.attempted = generation;
        self.retry_at = None;
        Some(pending)
    }

    /// Notes what an attempt [`Self::due`] asked for came to: a run that now goes on, or a refusal.
    pub(super) fn resumed<B: SessionBackend + Send + Sync + 'static>(
        &mut self,
        actor: &StoreActor<B>,
        pending: usize,
    ) {
        if actor.run.is_some() {
            self.in_flight = Some(pending);
        } else {
            self.rearm_after_attempt(actor, pending);
        }
    }

    /// The attempt whose run just ended, to be given to [`Self::run_ended`] once the actor has
    /// recorded that end.
    pub(super) fn take_attempt(&mut self) -> Option<usize> {
        self.in_flight.take()
    }

    pub(super) fn run_ended<B: SessionBackend + Send + Sync + 'static>(
        &mut self,
        actor: &StoreActor<B>,
        attempt: Option<usize>,
    ) {
        if let Some(pending) = attempt {
            self.rearm_after_attempt(actor, pending);
        }
    }

    fn rearm_after_attempt<B: SessionBackend + Send + Sync + 'static>(
        &mut self,
        actor: &StoreActor<B>,
        pending: usize,
    ) {
        let Some(remaining) = actor.ready_saved_held_count() else {
            self.clear_retry();
            return;
        };
        if remaining < pending {
            // A synced terminal removed a saved answer. Take the next answer on the same
            // readiness signal; each immediate retry must shrink the remaining work.
            self.clear_retry();
            self.attempted = 0;
            return;
        }
        // A refusal or a park without a terminal gets the same bounded backoff as local
        // account-limit admission checks (30 seconds to ten minutes).
        self.failed_attempts = self.failed_attempts.saturating_add(1);
        let seconds = (30 << (self.failed_attempts - 1).min(5)).min(600);
        self.retry_at = Some(SleepAwareInstant::now() + std::time::Duration::from_secs(seconds));
    }

    fn clear_retry(&mut self) {
        self.retry_at = None;
        self.failed_attempts = 0;
    }

    pub(super) async fn wait(&mut self, registry: Option<&crate::registry::RegistryHandle>) {
        if let Some(registry) = registry {
            self.shutdown.get_or_insert_with(|| {
                (
                    registry.stopping_signal(),
                    registry.accepting_drain_signal(),
                )
            });
        }
        let shutdown = self.shutdown.as_ref();
        tokio::select! {
            _ = async { self.readiness.as_mut().unwrap().changed().await }, if self.readiness.is_some() => {},
            _ = async { sleep_until(self.retry_at.unwrap()).await }, if self.retry_at.is_some() => {},
            _ = async { shutdown.unwrap().0.cancelled().await }, if shutdown.is_some() => {},
            _ = async { shutdown.unwrap().1.cancelled().await }, if shutdown.is_some() => {},
            else => std::future::pending().await,
        }
    }
}

impl<B: SessionBackend + Send + Sync + 'static> StoreActor<B> {
    pub(super) async fn accept_held_result(
        &mut self,
        entry: HeldIntake,
        mailbox: Option<&mut Commands>,
    ) -> Result<HeldIntakeDecision, String> {
        let HeldIntake {
            slots,
            registration,
            tool_call_id,
            event_id,
            result,
        } = entry;
        if registration.bind != self.key || self.session.poisoned() {
            return Err("the session actor cannot confirm the held call".into());
        }
        let call = self.unfinished_run().and_then(|run| {
            let batch = run.open_batch.as_ref()?;
            let call = batch.calls.iter().find(|call| {
                call.id == tool_call_id
                    && call.intent
                    && call.terminal.is_none()
                    && call.key.as_deref() == Some(&registration.call_key)
            })?;
            let held = call.held_reply.as_ref().filter(|held| {
                held.batch_id == batch.batch_id
                    && held.tool_call_id == tool_call_id
                    && held.call_key == registration.call_key
                    && broca_protocol::same_module(&held.module, &registration.module)
            })?;
            Some((run, call, held))
        });
        let Some((run, call, held)) = call else {
            return crate::late_results_puller::confirmed_held_result(
                &self.session,
                &registration,
                &tool_call_id,
                &event_id,
            )
            .await;
        };
        if let Some(saved) = &call.saved_held_result {
            slots.discard_deposit(&registration, &tool_call_id);
            slots.close_call_release(&registration.module, &registration.call_key);
            return Ok(HeldIntakeDecision::saved_event(&saved.event_id, &event_id));
        }
        if self.inert_run() {
            return Err(crate::held_slots::HELD_UNTIL_RESTART.into());
        }
        let kept = self.freeze_keeps_run();
        let live = self
            .run
            .as_ref()
            .filter(|active| active.run_id.0 == run.run_id);
        if self.run.is_none() && (self.restart_stopping() || self.is_accepting_drain()) {
            return Err(crate::held_slots::HELD_UNTIL_RESTART.into());
        }
        let live_step_boundary =
            run.paused.is_none() && live.is_some_and(|active| !active.cancel.is_cancelled());
        if (self.run.is_some() && live.is_none())
            || live.is_some_and(|active| active.cancel.is_cancelled())
            || run
                .cancel
                .is_some_and(|point| point != CancelPoint::StepBoundary || !live_step_boundary)
        {
            return Err("the held call is closing or changing owners".into());
        }
        let result = result
            .filter(|result| *result.tool_call_id() == tool_call_id)
            .ok_or("the feed entry did not map to the registered held call")?;
        if kept {
            if self.run.is_some() || !self.waiting_on_hold() {
                return Err("the frozen held batch has not parked".into());
            }
            if result.has_files() {
                return Err(crate::held_slots::HELD_UNTIL_THAW.into());
            }
            // Nothing is written before the hooks have answered: the record may leave with the chat
            // for another harness, and what a hook takes out must not leave with it.
            let run_id = run.run_id.clone();
            let (batch_id, module) = (held.batch_id.clone(), held.module.clone());
            let hooks = self.late_hooks(&registration.call_key).await?;
            // A result of the runner's own needs no hook, but is marked all the same: nothing in it
            // tells the thaw that no provider wrote it. An unknown outcome names itself.
            let hooked = hooks.subscribed() && !result.is_outcome_unknown();
            let unanswered = !result.answered_by_provider();
            let settled = self
                .while_serving_run(hooks.settle(result), mailbox, &mut Default::default())
                .await?;
            // A stop while the hooks were asked closes the call. The provider still has the entry.
            if self.run.is_some() || !self.waiting_on_hold() {
                return Err("the held call was closed while its hooks were asked".into());
            }
            let record = Record::HarnessHeldResult(Arc::new(
                broca_session_store::record::HarnessHeldResult {
                    run_id,
                    batch_id,
                    tool_call_id: tool_call_id.clone(),
                    module,
                    call_key: registration.call_key.clone(),
                    event_id,
                    result: settled.result,
                    hooked: hooked.then(|| broca_session_store::record::HookedHeldResult {
                        reason: settled.reason,
                        hooks: settled.hooks.map(|hooks| {
                            serde_json::to_value(hooks)
                                .expect("hook metadata serializes")
                                .into()
                        }),
                        unanswered: unanswered.then_some(true),
                    }),
                },
            ));
            self.session
                .require_saved_held_result()
                .await
                .map_err(|error| format!("{error:?}"))?;
            let saved = self.append_own(record).await;
            if saved.is_ok() || self.session.poisoned() {
                // Even if a failed sync is later recovered, an older live deposit must never
                // take that record's place when the parked batch thaws.
                slots.discard_deposit(&registration, &tool_call_id);
            }
            saved?;
            slots.close_call_release(&registration.module, &registration.call_key);
            return Ok(HeldIntakeDecision::Saved);
        }
        if self.run.is_none() && !matches!(run.resolution(), Resolution::ProviderHeld(_)) {
            return Err("the held batch is not eligible to resume".into());
        }
        let synced = slots.deposit_entry(
            &registration,
            &tool_call_id,
            (&run.run_id, &held.batch_id),
            event_id,
            result,
        )?;
        self.resume_held().await?;
        let cancel = self.run.as_ref().map(|active| active.cancel.clone());
        Ok(HeldIntakeDecision::WaitForTerminal { synced, cancel })
    }

    /// Make the held pause durable before serving commands or attempting saved-result admission.
    /// A run that a freeze keeps in a pause stays in that one.
    pub(super) async fn park_held(&mut self) -> bool {
        let kept = self.freeze_keeps_run();
        let Some(run) = self.session.operations().run.as_ref() else {
            return false;
        };
        if !super::recovery_decision::waits_on_hold(run, kept) {
            return false;
        }
        if run.paused != Some(broca_protocol::PauseReason::ToolHeld) {
            let record = Record::Pause(broca_session_store::record::Pause {
                run_id: run.run_id.clone(),
                reason: broca_protocol::PauseReason::ToolHeld,
                ts_ms: broca_core::clock::epoch_millis(),
                error: None,
                account_limit: None,
                spend_limit: None,
                routing_admission: None,
            });
            if let Err(error) = self.append_own(record).await {
                tracing::error!(target: "broca.store_actor", %error, "could not park a provider-held run on recovery");
                return true;
            }
        }
        self.rearm_held_release().await;
        true
    }

    /// Answers the late results deposited for calls of this session that no longer wait for
    /// one, because their run was stopped or replaced: nothing else would empty their slots,
    /// and the feed that delivered them would wait for a run that has ended. A call's terminal
    /// and its run's end are always written durably, so what the session holds in memory is
    /// enough, unless a write failed: then the end may be in memory only, and the next open
    /// decides.
    pub(super) fn settle_ended_calls(&self) {
        if self.session.poisoned() {
            return;
        }
        if let Some(lifecycle) = self.executor.provider_held_lifecycle() {
            let waiting: Vec<&str> = self
                .unfinished_run()
                .into_iter()
                .flat_map(held_release::open_holds)
                .map(|held| held.call_key.as_str())
                .collect();
            lifecycle.settle_ended_calls(&self.key, &waiting);
        }
    }

    /// Whether a run whose task just parked has to go on for a late result that was handed over
    /// while it ran. Not when its batch already wrote that result down and paused for another held
    /// call: resuming then would only pause again.
    pub(super) fn parked_with_a_result(&self) -> bool {
        self.held_resume_owed
            && self
                .executor
                .provider_held_lifecycle()
                .is_none_or(|lifecycle| {
                    let mut open = self
                        .unfinished_run()
                        .into_iter()
                        .flat_map(held_release::open_holds);
                    open.any(|held| lifecycle.result_waits(&self.key, &held.call_key))
                })
    }

    /// A saved result is its own wake once thawed. Neither a feed deposit nor a pending hold on
    /// a sibling should decide whether we try this continuation.
    pub(super) fn saved_held_ready(&self) -> bool {
        self.ready_saved_held_count().is_some()
    }

    fn ready_saved_held_count(&self) -> Option<usize> {
        if self.inert_run()
            || self.terminal_held()
            || self.run.is_some()
            || self.freeze_keeps_run()
            || self.session.poisoned()
        {
            return None;
        }
        let run = self.unfinished_run().filter(|run| run.cancel.is_none())?;
        let batch = run.open_batch.as_ref()?;
        let pending = (0..batch.calls.len())
            .filter(|&position| batch.saved_held_result(position).is_some())
            .count();
        (pending != 0
            && matches!(run.resolution(), Resolution::ProviderHeld(_))
            && !self.restart_stopping()
            && !self.leaves_runs_for_later())
        .then_some(pending)
    }

    pub(super) async fn resume_saved_held(&mut self) {
        if !self.waiting_on_hold() {
            self.park_held().await;
            if self.session.poisoned() {
                return;
            }
        }
        if let Err(error) = self.resume_held().await {
            tracing::warn!(target: "broca.store_actor", %error, "could not resume a saved held result");
        }
    }

    /// Lets the held run go on with what was handed over for it. The error is why it can't now. A
    /// result it doesn't take stays with its provider, which hands it over again.
    pub(super) async fn resume_held(&mut self) -> Result<(), String> {
        if self.inert_run() {
            return Err(unserved("resuming this stored run"));
        }
        let resumed = self.continue_held().await;
        if self.run.is_none() {
            self.results_not_taken();
        }
        resumed
    }

    /// Tells whoever handed a late result over that no run takes it now. The provider's feed waits
    /// for this chat before it goes on to the next one.
    pub(super) fn results_not_taken(&self) {
        if let Some(lifecycle) = self.executor.provider_held_lifecycle() {
            lifecycle.results_not_taken(&self.key);
        }
    }

    async fn continue_held(&mut self) -> Result<(), String> {
        if self.terminal_held() {
            return Ok(());
        }
        self.settle_ended_calls();
        if self.freeze_keeps_run() && (self.run.is_none() || self.paused().is_some()) {
            // The held batch cannot sync the deposit until thaw. Leave the provider's entry
            // unacknowledged, without delaying other deliveries for this provider's feed.
            return Err("session_moving: the held run is frozen".into());
        }
        if self.is_accepting_drain() && self.run.is_none() {
            return Ok(());
        }
        if self.stop_alls.hold_runs() && self.run.is_none() {
            // The result stays in its slot. Its provider keeps it, too, and its feed goes on to
            // other chats meanwhile.
            self.stop_alls.defer_held();
            return Ok(());
        }
        if self.run.is_some() {
            // The live batch usually takes the deposited result directly. If it has already
            // decided to park, its terminal handler owes the continuation instead.
            self.held_resume_owed = true;
            return Ok(());
        }
        // A module shutting down doesn't take up a held run: it stays parked for the next
        // process, which a resume under the stop would only find already stopping.
        if self.restart_stopping() {
            return Err("session actor is closing".into());
        }
        let Some(run) = self.session.operations().run.as_ref().filter(|run| {
            run.finished.is_none() && matches!(run.resolution(), Resolution::ProviderHeld(_))
        }) else {
            return Ok(());
        };
        let start = self.recovery_start(run)?;
        self.resume_run(start).await.map_err(String::from)
    }
}

#[cfg(all(test, feature = "test-clock"))]
mod wake_tests {
    use super::*;

    /// A saved answer that couldn't be taken waits up to ten minutes. A night that passed
    /// meanwhile ends the wait at the wake.
    #[tokio::test(start_paused = true)]
    async fn a_saved_answer_is_tried_again_at_the_wake() {
        let minutes = |minutes: u64| std::time::Duration::from_secs(minutes * 60);
        let watcher = tokio::spawn(broca_core::clock::watch_for_wakes());
        let mut wake = SavedHeldWake::new(None);
        wake.retry_at = Some(SleepAwareInstant::now() + minutes(10));
        let started = tokio::time::Instant::now();
        let early = tokio::time::timeout(minutes(1), wake.wait(None)).await;
        assert!(early.is_err());
        broca_core::clock::pretend_sleep(minutes(8 * 60));
        wake.wait(None).await;
        assert!(started.elapsed() < minutes(2), "{:?}", started.elapsed());
        watcher.abort();
    }
}

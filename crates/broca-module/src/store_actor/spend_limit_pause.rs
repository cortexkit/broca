use super::*;
use broca_protocol::{PauseReason, SpendLimitReached};
use broca_records::record::AuthSelection;
use broca_session_loop::spend_limit::{CheckWait, ModelDispatch, ReleaseAccount, RunBudget};
use broca_session_store::fold::operations::Run;
use broca_session_store::session::StoredRecords;

const RECHECK_MS: u64 = 60_000;

mod dispatch;
mod repeat;
#[cfg(all(test, feature = "test-clock"))]
pub(super) use repeat::REPEAT_IN_TEST;
pub(super) use repeat::{repeat_answer, Answer};

enum Boundary {
    Limit(u64, Arc<broca_session_store::record::Pause>),
    Check(CheckWait),
    Unsettled(u64),
}

pub(super) struct TrackedBudget {
    run_id: RunId,
    budget: Arc<RunBudget>,
    recovered: bool,
}

pub(super) struct Timer {
    run_id: RunId,
    pause_seq: Option<u64>,
    wake_ms: u64,
    repeat: Option<repeat::Repeat>,
}

/// A read-only view taken at the terminal. Cleanup can keep reading this run after the actor
/// drains a newer send or closes the write lease.
struct FinishedSpend<B> {
    recovered: bool,
    run: Run,
    parts: SharedParts,
    records: Option<StoredRecords<B>>,
    last_seq: u64,
}

impl<B: SessionBackend> FinishedSpend<B> {
    async fn release_sign_in(&self, budget: &RunBudget) -> Result<Option<ReleaseAccount>, String> {
        let config = broca_session_loop::run::run_config_of_run(&self.run, &self.parts)
            .map_err(|error| format!("read the frozen run config: {error:?}"))?;
        let start = self.run.start.as_ref().ok_or("finished run has no start")?;
        let scope = start
            .scope
            .clone()
            .and_then(|scope| serde_json::from_value(scope).ok());
        let metered = |selection: &AuthSelection| budget.needs_check(selection);
        let read_selection = |value: &serde_json::Value| {
            serde_json::from_value::<AuthSelection>(value.clone())
                .map_err(|error| format!("read a frozen sign-in: {error}"))
        };

        // A plan may have changed while we were down. If no sign-in still looks
        // metered, the hold's id and a recorded sign-in can recover the old hold.
        let mut fallback = None;
        for selection in [
            config.auth_selection.clone(),
            start
                .auth_selection
                .as_ref()
                .map(read_selection)
                .transpose()?,
        ]
        .into_iter()
        .flatten()
        {
            if metered(&selection) {
                return Ok(Some(ReleaseAccount { scope, selection }));
            }
            if self.recovered && fallback.is_none() {
                fallback = Some(selection);
            }
        }
        if self.run.refrozen_auth.is_none() {
            return Ok(fallback.map(|selection| ReleaseAccount { scope, selection }));
        }

        // The first and last accounts need not be the only accounts the run used. Walk its
        // earlier selections in bounded batches, stopping at its start rather than scanning
        // the session's earlier runs.
        let records = self
            .records
            .as_ref()
            .ok_or("finished run has no detached record reader")?;
        let mut last = self.last_seq;
        while last > 0 {
            let first = last.saturating_sub(255).max(1);
            let batch = records
                .records_between(first, last)
                .await
                .map_err(|error| format!("read the run's account history: {error:?}"))?;
            for (_, record) in batch.into_iter().rev() {
                match record {
                    Record::AuthRefrozen(auth) if auth.run_id == self.run.run_id => {
                        let selection = read_selection(&auth.auth_selection)?;
                        if metered(&selection) {
                            return Ok(Some(ReleaseAccount { scope, selection }));
                        }
                    }
                    Record::RunStart(start) if start.run_id == self.run.run_id => {
                        return Ok(fallback.map(|selection| ReleaseAccount { scope, selection }));
                    }
                    _ => {}
                }
            }
            last = first - 1;
        }
        Err("could not find the start of the finished run's account history".into())
    }
}

impl<B: SessionBackend + Send + Sync + 'static> StoreActor<B> {
    pub(super) fn track_model_budget(&mut self, budget: Arc<RunBudget>) {
        if let Some(run) = self.unfinished_run() {
            self.spend_budget = Some(TrackedBudget {
                run_id: RunId(run.run_id.clone()),
                budget,
                recovered: false,
            });
        }
    }

    pub(super) fn budget_disputed(&self, run_id: &RunId) -> bool {
        self.spend_budget
            .as_ref()
            .is_some_and(|item| item.run_id == *run_id && item.budget.disputed())
    }

    pub(super) async fn budget_for(
        &mut self,
        run_id: &RunId,
        mode: StoreRunMode,
    ) -> Option<Arc<RunBudget>> {
        if let Some(tracked) = self
            .spend_budget
            .as_ref()
            .filter(|item| item.run_id == *run_id)
        {
            return Some(tracked.budget.clone());
        }
        let budget = Arc::new(
            RunBudget::new(self.executor.spend_budget()?, self.key.clone())
                .from_recovery(mode != StoreRunMode::Fresh)
                .with_payer_fence(self.payer_fence.clone(), self.retention_clock.clone()),
        );
        if mode != StoreRunMode::Fresh {
            self.recover_budget_dispatch(run_id, &budget).await;
        }
        if let Some(run) = self
            .session
            .operations()
            .run
            .as_ref()
            .filter(|run| run.run_id == run_id.0)
        {
            budget.started_with_model_placement(run);
        }
        if self.had_linked_payer() {
            if let Some(question) = self
                .session
                .operations()
                .run
                .as_ref()
                .filter(|run| run.run_id == run_id.0)
                .and_then(|run| run.step_spend_question())
            {
                // A changed payer can end the run before the spending code runs. Recover the
                // recorded hold for cleanup without asking the Tracker about an ended run.
                budget.recover_spend_check(question);
            }
        }
        self.spend_budget = Some(TrackedBudget {
            run_id: run_id.clone(),
            budget: budget.clone(),
            recovered: mode != StoreRunMode::Fresh,
        });
        // The run may have been asked for before under this id and refused before its start. That
        // try gave its hold back, and this one gets another.
        self.spend_release_scheduled = None;
        Some(budget)
    }

    pub(super) async fn release_finished_budget(&mut self, run_id: &RunId) {
        let finished = self
            .session
            .operations()
            .run
            .as_ref()
            .filter(|run| run.run_id == run_id.0);
        if self.spend_release_scheduled.as_ref() == Some(run_id)
            || finished.is_some_and(|run| run.finished.is_none())
        {
            return;
        }
        if let Some(timer) = self
            .spend_limit_timer
            .as_mut()
            .filter(|timer| timer.run_id == *run_id)
        {
            timer.stop_repeat();
        }
        let abandoned = self.ended_spend_pause.take_if(|(id, _)| id == run_id);
        // A mismatch doesn't prove the earlier hold or card is unused. Consult the
        // durable end as well when cleanup has no live budget after a restart.
        if finished
            .and_then(|run| run.end_error.as_ref())
            .is_some_and(|error| {
                error["provider_code"] == broca_wire::ACCOUNT_SELECTION_FINAL
                    && error["cause"] == broca_protocol::error::SPENDING_PLACEMENT_CHANGED
            })
            || self.budget_disputed(run_id)
        {
            self.spend_budget.take_if(|item| item.run_id == *run_id);
            self.spend_release_scheduled = Some(run_id.clone());
            return;
        }
        // A step can leave an extension unanswered after a queued placement was granted.
        // The original reservation uses the saved placement ID, not the abandoned step ID.
        let earlier_placement = abandoned.as_ref().is_some_and(|(_, pause)| {
            pause.question == broca_session_store::record::SpendLimitQuestion::BudgetOwner
                && finished.is_some_and(|run| {
                    run.refrozen_auth.is_some()
                        && run
                            .start
                            .as_ref()
                            .and_then(|start| start.queued_placement_id().ok().flatten())
                            .is_some_and(|id| id != pause.request_id)
                })
        });
        // A question can be abandoned in the opening batch, before the turn
        // ever showed a spending pause. It must not be asked again either.
        let abandoned_unsettled =
            self.session
                .head()
                .names(broca_records::floor::SPENDING_UNSETTLED_FEATURE)
                && match self.session.newest_pause(&run_id.0).await {
                    Ok(pause) => pause
                        .is_some_and(|(_, pause)| pause.reason == PauseReason::SpendingUnsettled),
                    // Without the pause, cleanup cannot tell whether a zero estimate would repeat
                    // an unsettled question. Release only a hold whose ID is already known.
                    Err(_) => true,
                };
        let no_lookup = abandoned_unsettled
            || self.payer_locked()
            || self.linked_payer()
            || (abandoned.is_some() && !earlier_placement)
            || self.terminal_spending.verified_end(run_id)
            || self.terminal_quarantined(&run_id.0)
            || finished
                .and_then(|run| run.start.as_ref())
                .is_some_and(|start| start.abandoned_routing_admission().is_some());
        if let Some(abandoned) = abandoned {
            // An invalid placement cannot identify a spending question to withdraw.
            if self.executor.spending_cards().is_none()
                && finished
                    .and_then(|run| run.start.as_ref())
                    .is_none_or(|start| start.queued_placement_id().is_ok())
            {
                crate::spend_card::withdraw(&self.executor, abandoned);
            }
        }
        if self.marked_cancelled_run.as_ref() == Some(run_id)
            && finished
                .and_then(broca_session_loop::spend_limit::FirstStepGrant::unused_hold)
                .is_none()
            && !self
                .spend_budget
                .as_ref()
                .is_some_and(|item| item.run_id == *run_id && item.budget.has_hold())
        {
            // A cancelled marked run can release a known hold, but cannot look up a missing one.
            // Settle cleanup even if a later call could construct a fresh budget for this run.
            self.spend_release_scheduled = Some(run_id.clone());
            self.spend_budget.take_if(|item| item.run_id == *run_id);
            return;
        }
        let budget = if self
            .spend_budget
            .as_ref()
            .is_some_and(|item| item.run_id == *run_id)
        {
            self.spend_budget
                .take()
                .map(|item| (item.budget, item.recovered))
        } else if finished.is_some() {
            // Some ends (such as an expired restart pause) have no executor job.
            if let Some(owner) = self.executor.spend_budget() {
                let budget = Arc::new(RunBudget::new(owner, self.key.clone()));
                self.recover_budget_dispatch(run_id, &budget).await;
                Some((budget, true))
            } else {
                None
            }
        } else {
            None
        };
        let Some((budget, recovered)) = budget else {
            return;
        };
        if let Some(run) = finished {
            budget.recover_unused_first_step_hold(run);
            budget.mark_run_ended();
        }
        if no_lookup {
            // A zero estimate can claim an approval given after Stop. A reservation
            // whose ID was lost on restart must expire at the spending service.
            self.spend_release_scheduled = Some(run_id.clone());
            if self.had_linked_payer() {
                let (closed, stop) = self.registry.as_ref().map_or_else(
                    || (Arc::default(), [None, None]),
                    |registry| {
                        (
                            registry.linked_release_signal(&self.key),
                            [
                                Some(registry.accepting_drain_signal()),
                                Some(registry.seal_signal()),
                            ],
                        )
                    },
                );
                budget.release_linked_hold(&run_id.0, closed, stop);
            } else {
                budget.release_abandoned_hold(&run_id.0);
            }
            return;
        }
        // Some runs end without the run loop, which would have told the budget how the run started.
        if let Some(run) = finished {
            budget.started_with_model_placement(run);
        }
        if let Some(start) = finished.and_then(|run| run.start.as_ref()) {
            budget.started_with(start);
        }
        let source = finished.filter(|_| !budget.has_hold()).map(|run| {
            Arc::new(FinishedSpend {
                recovered,
                run: run.clone(),
                parts: self.parts.clone(),
                records: self
                    .readers
                    .as_ref()
                    .map(|reader| self.session.stored_records(reader())),
                last_seq: self.session.next_seq().saturating_sub(1),
            })
        });
        #[cfg(all(test, feature = "test-clock"))]
        let fault = self.spend_release_config_fault.clone();
        let release_budget = budget.clone();
        // This records ownership of the cleanup attempt, not a successful owner reply.
        self.spend_release_scheduled = Some(run_id.clone());
        budget
            .release(&run_id.0, move || {
                let source = source.clone();
                let budget = release_budget.clone();
                #[cfg(all(test, feature = "test-clock"))]
                let fault = fault.clone();
                async move {
                    #[cfg(all(test, feature = "test-clock"))]
                    if fault.swap(false, std::sync::atomic::Ordering::SeqCst) {
                        return Err("injected finished-run config read failure".into());
                    }
                    match source {
                        Some(source) => {
                            // The backend's read futures run on one thread, like the detached
                            // reader we use to build the media index.
                            tokio::task::spawn_blocking(move || {
                                futures::executor::block_on(source.release_sign_in(&budget))
                            })
                            .await
                            .map_err(|error| {
                                format!("finished-run account reader stopped: {error}")
                            })?
                        }
                        None => Ok(None),
                    }
                }
            })
            .await;
    }

    async fn recover_budget_dispatch(&self, run_id: &RunId, budget: &RunBudget) {
        let dispatch = match self.session.open_log_records().await {
            Ok(records) => dispatch::recovered(&run_id.0, &records),
            Err(_) => ModelDispatch::Unknown,
        };
        budget.recover_model_dispatch(dispatch);
    }

    /// Live snapshots can show a card opening or closing after the pause. The stream and bus
    /// keep the evidence from the pause record so replay at the same cursor stays identical.
    pub(super) fn live_spend_limit(&self) -> Option<SpendLimitReached> {
        let tracked = self.spend_budget.as_ref()?;
        let run = self.session.operations().run.as_ref()?;
        (run.run_id == tracked.run_id.0
            && run.finished.is_none()
            && run.paused == Some(PauseReason::SpendLimit))
        .then(|| tracked.budget.latest())
        .flatten()
        .map(|mut latest| {
            latest.causes = None;
            latest
        })
    }

    async fn spend_boundary(&self) -> Result<Option<(RunId, u64, Boundary)>, String> {
        #[cfg(all(test, feature = "test-clock"))]
        if self
            .spend_boundary_fault
            .swap(false, std::sync::atomic::Ordering::SeqCst)
        {
            return Err("injected spend boundary read failure".into());
        }
        let Some(run) = self.session.operations().run.as_ref().filter(|run| {
            run.finished.is_none()
                && run.cancel.is_none()
                && matches!(
                    run.paused,
                    Some(
                        PauseReason::SpendLimit
                            | PauseReason::SpendCheck
                            | PauseReason::SpendingUnsettled
                    )
                )
        }) else {
            return Ok(None);
        };
        let pause = self
            .session
            .newest_pause(&run.run_id)
            .await
            .map_err(|error| format!("{error:?}"))?;
        Ok(pause.and_then(|(seq, pause)| {
            if run.paused != Some(pause.reason) || pause.run_id != run.run_id {
                return None;
            }
            let boundary = match pause.reason {
                PauseReason::SpendingUnsettled => {
                    Boundary::Unsettled(pause.unsettled.as_ref()?.deadline_ms())
                }
                PauseReason::SpendLimit => Boundary::Limit(
                    if crate::paid_key::recovering(run) {
                        broca_session_loop::account_move::paid::spend_hold(run, seq, &pause)?
                    } else {
                        pause.spend_limit.as_ref()?.detail.limit.resets_at_ms
                    },
                    pause,
                ),
                PauseReason::SpendCheck
                    if pause.spend_limit.is_none()
                        && pause.routing_admission.is_none()
                        && pause.account_limit.is_none()
                        && pause.error.is_none() =>
                {
                    let since = pause.ts_ms?;
                    Boundary::Check(
                        if broca_session_loop::key_search::searches_another_key_at_a_limit()
                            && run.key_search().is_some()
                        {
                            CheckWait::for_key_search(run, since)
                        } else {
                            CheckWait::from_run(run, since)
                        },
                    )
                }
                _ => return None,
            };
            Some((RunId(run.run_id.clone()), seq, boundary))
        }))
    }

    pub(super) async fn arm_spend_limit(&mut self, at_open: bool) {
        let unsettled = self.has_unsettled_spending_pause();
        let held = self.terminal_held() || (!unsettled && self.inert_run());
        if held || (!unsettled && self.harness_frozen()) {
            if held || !self.has_waiting_repeat() {
                self.spend_limit_timer = None;
            }
            self.spend_roster = None;
            return;
        }
        if self.run.is_some() {
            return;
        }
        self.spend_limit_timer = match self.spend_boundary().await {
            Ok(Some((run_id, pause_seq, first)))
                if matches!(first, Boundary::Check(_) | Boundary::Unsettled(_))
                    || self
                        .budget_for(&run_id, StoreRunMode::RecheckSpendLimit)
                        .await
                        .is_some() =>
            {
                let now = (self.now_ms)();
                let wake_ms = match &first {
                    Boundary::Unsettled(_) if at_open => now,
                    Boundary::Unsettled(deadline) => *deadline,
                    Boundary::Check(check) => check.next(now),
                    Boundary::Limit(_, _) if at_open => now,
                    Boundary::Limit(reset, _) => {
                        let paid = self
                            .session
                            .operations()
                            .run
                            .as_ref()
                            .is_some_and(crate::paid_key::recovering);
                        let wake = if paid {
                            *reset
                        } else {
                            self.live_spend_limit()
                                .map_or(*reset, |detail| detail.limit.resets_at_ms)
                        };
                        next_wake(now, wake)
                    }
                };
                let mut timer = Timer {
                    run_id,
                    pause_seq: Some(pause_seq),
                    wake_ms,
                    repeat: None,
                };
                if let Boundary::Limit(_, pause) = first {
                    self.arm_waiting_repeat(&mut timer, now, &pause);
                }
                Some(timer)
            }
            Ok(_) => None,
            Err(error) => {
                tracing::warn!(target: "broca.store_actor", %error, "spend-limit timer could not read its pause");
                self.session
                    .operations()
                    .run
                    .as_ref()
                    .filter(|run| {
                        run.finished.is_none()
                            && run.cancel.is_none()
                            && matches!(
                                run.paused,
                                Some(
                                    PauseReason::SpendLimit
                                        | PauseReason::SpendCheck
                                        | PauseReason::SpendingUnsettled
                                )
                            )
                    })
                    .map(|run| Timer {
                        run_id: RunId(run.run_id.clone()),
                        pause_seq: None,
                        wake_ms: next_wake((self.now_ms)(), 0),
                        repeat: None,
                    })
            }
        };
        let question = self.session.operations().run.as_ref().and_then(|run| {
            if run.paused == Some(PauseReason::SpendingUnsettled) {
                return None;
            }
            let question = run.step_spend_question()?.clone();
            Some((question, run.paused == Some(PauseReason::SpendCheck)))
        });
        if let Some((question, watches_roster)) =
            question.filter(|_| self.spend_limit_timer.is_some())
        {
            let id = RunId(question.run_id().to_owned());
            if let Some(budget) = self.budget_for(&id, StoreRunMode::RecheckSpendLimit).await {
                budget.recover_spend_check(&question);
                if watches_roster && self.spend_roster.is_none() {
                    self.spend_roster = budget.spend_roster_changes();
                }
            }
            if !watches_roster {
                self.spend_roster = None;
            }
        } else {
            self.spend_roster = None;
        }
    }

    pub(super) async fn spend_roster_changed(&mut self) {
        let Some(timer) = self.spend_limit_timer.as_mut() else {
            return;
        };
        let Some(tracked) = self
            .spend_budget
            .as_ref()
            .filter(|budget| budget.run_id == timer.run_id)
        else {
            return;
        };
        if tracked.budget.spend_owner_returned().await {
            timer.wake_ms = timer.wake_ms.min((self.now_ms)());
        }
    }

    pub(super) fn spend_deadline(&self) -> Option<u64> {
        self.spend_limit_timer
            .as_ref()
            .filter(|_| {
                !self.stopping
                    && !self.stop_alls.hold_runs()
                    && self.registry.as_ref().is_none_or(|registry| {
                        registry.restart_resume_ready()
                            && !registry.is_stopping()
                            && !registry.is_accepting_drain()
                    })
            })
            .map(|timer| timer.wake_ms)
    }

    pub(super) async fn wake_spend_limit(&mut self) {
        let unsettled = self.has_unsettled_spending_pause();
        let held = self.terminal_held() || (!unsettled && self.inert_run());
        if held || (!unsettled && self.harness_frozen()) {
            if held || !self.has_waiting_repeat() {
                self.spend_limit_timer = None;
            }
            return;
        }
        let Some(now) = self
            .spend_deadline()
            .filter(|deadline| *deadline <= (self.now_ms)())
        else {
            return;
        };
        let timer = self
            .spend_limit_timer
            .as_ref()
            .expect("deadline belongs to the timer");
        match self.spend_boundary().await {
            Ok(Some((id, seq, boundary)))
                if id == timer.run_id && timer.pause_seq.is_none_or(|expected| seq == expected) =>
            {
                // Expiry must not depend on admitting another executor job. In particular,
                // an unavailable sign-in must not turn a due deadline into a busy loop.
                let error = match boundary {
                    Boundary::Unsettled(_) => {
                        Some(broca_session_loop::spend_limit::spending_unsettled_error())
                    }
                    Boundary::Check(wait)
                        if wait.expired((self.now_ms)()) && !self.linked_payer() =>
                    {
                        Some(CheckWait::unavailable())
                    }
                    _ => None,
                };
                if let Some(error) = error {
                    self.record_terminal_error(&id, &error).await;
                    if self.session.poisoned() || self.unfinished_run().is_some() {
                        if let Some(timer) = self.spend_limit_timer.as_mut() {
                            timer.wake_ms = (self.now_ms)().saturating_add(1_000);
                        }
                        return;
                    }
                    self.spend_limit_timer = None;
                    self.release_finished_budget(&id).await;
                    self.bill_owed().await;
                    self.drain().await;
                    return;
                }
            }
            Ok(_) => {
                self.spend_limit_timer = None;
                return;
            }
            Err(error) => {
                tracing::warn!(target: "broca.store_actor", %error, "spend-limit wake could not read its pause");
                if let Some(timer) = self.spend_limit_timer.as_mut() {
                    timer.wake_ms = next_wake((self.now_ms)().max(now), 0);
                }
                return;
            }
        }
        let run = self
            .session
            .operations()
            .run
            .as_ref()
            .expect("the pause owns the latest run");
        match self.recovery_start(run) {
            Ok(start) => {
                self.stage_waiting_decline();
                self.start_run(start, None, None, StoreRunMode::RecheckSpendLimit)
                    .await
            }
            Err(error) => {
                tracing::warn!(target: "broca.store_actor", %error, "spend-limit wake could not read its frozen start")
            }
        }
        if self.run.is_none() {
            self.clear_waiting_decline();
            self.arm_spend_limit(false).await;
        }
    }

    pub(super) fn has_unsettled_spending_pause(&self) -> bool {
        self.unfinished_run()
            .is_some_and(|run| run.paused == Some(PauseReason::SpendingUnsettled))
    }
}

fn next_wake(now: u64, reset: u64) -> u64 {
    // A reply can repeat a reset which already passed; don't ask in a tight loop about it.
    let poll = now.saturating_add(RECHECK_MS);
    if reset > now {
        poll.min(reset)
    } else {
        poll
    }
}

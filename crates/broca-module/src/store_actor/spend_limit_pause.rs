use super::*;
use broca_protocol::{PauseReason, SpendLimitReached};
use broca_records::record::AuthSelection;
use broca_session_loop::spend_limit::{ReleaseAccount, RunBudget};
use broca_session_store::fold::operations::Run;
use broca_session_store::session::StoredRecords;

const RECHECK_MS: u64 = 60_000;

pub(super) struct TrackedBudget {
    run_id: RunId,
    budget: Arc<RunBudget>,
    recovered: bool,
}

pub(super) struct Timer {
    run_id: RunId,
    pause_seq: Option<u64>,
    wake_ms: u64,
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
    pub(super) fn budget_for(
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
        let budget = Arc::new(RunBudget::new(
            self.executor.spend_budget()?,
            self.key.clone(),
        ));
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
            self.executor
                .spend_budget()
                .map(|owner| (Arc::new(RunBudget::new(owner, self.key.clone())), true))
        } else {
            None
        };
        let Some((budget, recovered)) = budget else {
            return;
        };
        // Some runs end without the run loop, which would have told the budget how the run started.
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

    async fn spend_boundary(&self) -> Result<Option<(RunId, u64, SpendLimitReached)>, String> {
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
                && run.paused == Some(PauseReason::SpendLimit)
        }) else {
            return Ok(None);
        };
        let pause = self
            .session
            .newest_pause(&run.run_id)
            .await
            .map_err(|error| format!("{error:?}"))?;
        Ok(pause.and_then(|(seq, pause)| {
            pause
                .spend_limit
                .as_ref()
                .map(|evidence| (RunId(run.run_id.clone()), seq, evidence.detail.clone()))
        }))
    }

    pub(super) async fn arm_spend_limit(&mut self, at_open: bool) {
        if self.harness_frozen() {
            self.spend_limit_timer = None;
            return;
        }
        if self.run.is_some() {
            return;
        }
        self.spend_limit_timer = match self.spend_boundary().await {
            Ok(Some((run_id, pause_seq, first)))
                if self
                    .budget_for(&run_id, StoreRunMode::RecheckSpendLimit)
                    .is_some() =>
            {
                let now = (self.now_ms)();
                let resets_at_ms = self.live_spend_limit().unwrap_or(first).limit.resets_at_ms;
                Some(Timer {
                    run_id,
                    pause_seq: Some(pause_seq),
                    wake_ms: if at_open {
                        now
                    } else {
                        next_wake(now, resets_at_ms)
                    },
                })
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
                            && run.paused == Some(PauseReason::SpendLimit)
                    })
                    .map(|run| Timer {
                        run_id: RunId(run.run_id.clone()),
                        pause_seq: None,
                        wake_ms: next_wake((self.now_ms)(), 0),
                    })
            }
        };
    }

    pub(super) fn spend_deadline(&self) -> Option<u64> {
        self.spend_limit_timer
            .as_ref()
            .filter(|_| {
                !self.stopping
                    && self.registry.as_ref().is_none_or(|registry| {
                        registry.restart_resume_ready()
                            && !registry.is_stopping()
                            && !registry.is_accepting_drain()
                    })
            })
            .map(|timer| timer.wake_ms)
    }

    pub(super) async fn wake_spend_limit(&mut self) {
        if self.harness_frozen() {
            self.spend_limit_timer = None;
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
            Ok(Some((id, seq, _)))
                if id == timer.run_id && timer.pause_seq.is_none_or(|expected| seq == expected) => {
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
                self.start_run(start, None, None, StoreRunMode::RecheckSpendLimit)
                    .await
            }
            Err(error) => {
                tracing::warn!(target: "broca.store_actor", %error, "spend-limit wake could not read its frozen start")
            }
        }
        if self.run.is_none() {
            self.arm_spend_limit(false).await;
        }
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

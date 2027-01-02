use super::*;

mod model_return;
use broca_protocol::{ErrorClass, PauseReason, ProviderError, RunFinishReason};
use broca_session_store::fold::operations::Resolution;

/// How long until a pause that couldn't be read just now is read again: as long as a spending pause
/// waits between two looks at its limit.
const READ_AGAIN_MS: u64 = 60_000;

/// A rebuildable scheduling hint. Only the current durable pause authorizes a wake.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct TimedPause {
    run_id: RunId,
    pause_seq: u64,
    pub resume_not_before_ms: u64,
    sign_in: bool,
}

/// The tries of one pause's wake that were refused for the moment. A computer that slept past the
/// wake asks before its network is back, when the vault can't renew an expired token yet.
pub(super) struct WakeRetry {
    run_id: RunId,
    helper: queued_send_wait::MissingHelper,
}

impl WakeRetry {
    pub(super) fn not_before_ms(&self) -> u64 {
        self.helper.ask_again_ms()
    }
}

/// Routing's completed sign-in continuation answer and retry schedule for one durable pause.
#[derive(Debug, Clone)]
pub(super) struct SignInCheck {
    pause: TimedPause,
    outcome: broca_session_loop::account_move::SignInOutcome,
    failed_checks: u32,
    retry_not_before_ms: u64,
}

impl SignInCheck {
    fn answer_floor(&self) -> u64 {
        match self.outcome {
            broca_session_loop::account_move::SignInOutcome::Hold { answered_at_ms, .. } => {
                answered_at_ms.saturating_add(30_000)
            }
            _ => 0,
        }
    }
    fn wake_ms(&self) -> Option<u64> {
        match self.outcome {
            broca_session_loop::account_move::SignInOutcome::Hold {
                until_ms: Some(until),
                ..
            } => Some(until.max(self.answer_floor()).max(self.retry_not_before_ms)),
            _ => None,
        }
    }
    fn may_ask(&self, now: u64) -> bool {
        match self.outcome {
            broca_session_loop::account_move::SignInOutcome::Hold { until_ms, .. } => {
                now >= self.answer_floor().max(self.retry_not_before_ms)
                    && until_ms.is_none_or(|until| now >= until)
            }
            _ => false,
        }
    }
}

impl<B: SessionBackend + Send + Sync + 'static> StoreActor<B> {
    /// The session's account-limit pause as its records hold it now. The error says whether the same
    /// read can succeed later.
    pub(super) async fn current_account_limit(&self) -> Result<Option<TimedPause>, PartReadError> {
        let damaged = |why: &str| PartReadError::Damaged(why.to_owned());
        let Some(run) = self.session.operations().run.as_ref().filter(|run| {
            run.finished.is_none()
                && run.cancel.is_none()
                && (run.resolution() == Resolution::Paused(PauseReason::AccountLimit)
                    || (run.resolution() == Resolution::Paused(PauseReason::AuthRequired)
                        && run.pending_model_readmission().is_some()))
        }) else {
            return Ok(None);
        };
        if crate::paid_key::recovering(run) {
            let Some((seq, pause)) = self
                .session
                .newest_pause(&run.run_id)
                .await
                .map_err(|error| PartReadError::session(&error))?
            else {
                return Ok(None);
            };
            return Ok(
                broca_session_loop::account_move::paid::account_hold(run, seq, &pause).map(
                    |until| TimedPause {
                        run_id: RunId(run.run_id.clone()),
                        pause_seq: seq,
                        resume_not_before_ms: until,
                        sign_in: false,
                    },
                ),
            );
        }
        if run.account_limit_pause.is_none() && run.pending_model_readmission().is_some() {
            // Reading and waking a return written by a later build must work
            // even when starting a model change is disabled in this build.
            return self.current_model_return(run).await;
        }
        let pause: broca_records::record::AccountLimitPause = serde_json::from_value(
            run.account_limit_pause
                .clone()
                .ok_or_else(|| damaged("account-limit pause has no recovery evidence"))?,
        )
        .map_err(|error| damaged(&format!("account-limit pause recovery evidence: {error}")))?;
        let selection: Option<broca_records::record::AuthSelection> = match &run.refrozen_auth {
            Some(selection) => {
                Some(serde_json::from_value(selection.clone()).map_err(|error| {
                    damaged(&format!(
                        "account-limit pause credential selection: {error}"
                    ))
                })?)
            }
            None => self
                .latest_admission()?
                .and_then(|admission| admission.auth_selection),
        };
        let selection = selection
            .ok_or_else(|| damaged("account-limit pause has no frozen credential selection"))?;
        if selection.credential_id != pause.credential_id {
            return Err(damaged(
                "account-limit pause does not match the frozen credential selection",
            ));
        }
        let (pause_seq, recorded) = self
            .session
            .newest_pause(&run.run_id)
            .await
            .map_err(|error| PartReadError::session(&error))?
            .ok_or_else(|| damaged("account-limit pause has no recorded sequence"))?;
        let error: Option<ProviderError> = recorded
            .error
            .as_ref()
            .map(|error| serde_json::from_value(error.parse()))
            .transpose()
            .map_err(|error| damaged(&format!("account-limit pause source error: {error}")))?;
        if recorded.reason != PauseReason::AccountLimit
            || recorded
                .account_limit
                .as_ref()
                .map(broca_protocol::json::Json::parse)
                != run.account_limit_pause
        {
            return Err(damaged(
                "account-limit pause does not match its folded evidence",
            ));
        }
        if error
            .as_ref()
            .is_none_or(|error| error.class != ErrorClass::Transient)
        {
            return Err(damaged(
                "account-limit pause does not carry a transient source error",
            ));
        }
        let routing_wait = error.as_ref().is_some_and(|error| {
            error
                .account_continue
                .as_ref()
                .is_some_and(|answer| answer.is_concurrency_refusal())
        });
        if routing_wait
            && !error.as_ref().is_some_and(|error| {
                error.is_account_limit_exhausted()
                    && matches!(
                        error.limit_window.as_deref(),
                        Some("five_hour" | "seven_day")
                    )
                    && pause.disposition
                        == broca_protocol::provider::AccountLimitDisposition::ACCOUNT
                    && broca_core::account_limit_pause::routing_pause_deadline(
                        error,
                        pause.paused_at_ms,
                    ) == Some(pause.resume_not_before_ms)
            })
        {
            return Err(damaged(
                "routing pause does not carry its classified quota error and bounded wake",
            ));
        }
        let failed = pause.failed_attempt_seq;
        // The failed attempt is one of the run's last records, so a run that paused in this
        // process still has it in memory.
        let attempts = match self.session.kept_from(failed) {
            Some(records) => records,
            None => self
                .session
                .records_between(failed, failed)
                .await
                .map_err(|error| PartReadError::session(&error))?,
        };
        let matched_attempt = attempts.iter().any(|(seq, record)| {
            if *seq != failed || *seq >= pause_seq {
                return false;
            }
            let Record::Attempt(attempt) = record else {
                return false;
            };
            // Routing waits use the pause's classified error instead of billing evidence, so a
            // rolled-back reader can read the pause but cannot wake it without that evidence.
            let source_matches = if routing_wait {
                matches!(attempt.outcome.as_str(), "http_error" | "provider_error")
            } else {
                attempt
                    .billing
                    .as_ref()
                    .map(broca_protocol::json::Json::parse)
                    .as_ref()
                    .and_then(|billing| billing.get("account_limit_disposition"))
                    == serde_json::to_value(pause.disposition).ok().as_ref()
            };
            source_matches
                && attempt.run_id == run.run_id
                && attempt.step_id == pause.failed_step.0
                && attempt.attempt == pause.attempt
                && attempt.request_body_len == pause.request_body_len
                && broca_session_store::codec::hex(&attempt.request_body_sha256.0)
                    == pause.request_body_sha256
                && pause
                    .attempt_id
                    .as_ref()
                    .is_none_or(|id| Some(id.as_str()) == attempt.attempt_id.as_deref())
        });
        if !matched_attempt {
            return Err(damaged(
                "account-limit pause does not reference its source-classified failed attempt",
            ));
        }
        Ok(Some(TimedPause {
            run_id: RunId(run.run_id.clone()),
            pause_seq,
            resume_not_before_ms: pause.resume_not_before_ms,
            sign_in: false,
        }))
    }

    pub(super) async fn arm_account_limit(&mut self) {
        self.account_limit_timer = None;
        if self.inert_run() || self.terminal_held() || self.freeze_keeps_run() || self.run.is_some()
        {
            return;
        }
        match self.current_account_limit().await {
            Ok(pause) => self.account_limit_timer = pause,
            Err(error) => {
                tracing::warn!(target: "broca.store_actor", %error, "account-limit timer could not be rebuilt");
                let again = self.read_again_at(&error).zip(self.unfinished_run());
                self.account_limit_timer = again.map(|(at, run)| TimedPause {
                    run_id: RunId(run.run_id.clone()),
                    // No pause has this position, so the next look only finds the real one.
                    pause_seq: 0,
                    resume_not_before_ms: at,
                    sign_in: false,
                });
            }
        }
        if self
            .session
            .operations()
            .run
            .as_ref()
            .is_some_and(crate::paid_key::recovering)
        {
            if let Some(timer) = self
                .account_limit_timer
                .as_mut()
                .filter(|timer| !timer.sign_in)
            {
                let now = (self.now_ms)();
                if timer.resume_not_before_ms <= now {
                    // A missing answer leaves the same durable hold current. The timer may
                    // repeat its question without inventing another hold or polling immediately.
                    timer.resume_not_before_ms = now.saturating_add(1_000);
                }
            }
        }
        if self.account_limit_timer.is_none() {
            let Some(check) = &self.sign_in_check else {
                return;
            };
            let Some(wake) = check.wake_ms() else {
                return;
            };
            let expected = check.pause.clone();
            match self.current_sign_in().await {
                Ok(Some(mut current)) => {
                    if current.run_id == expected.run_id && current.pause_seq == expected.pause_seq
                    {
                        current.resume_not_before_ms = wake;
                        self.account_limit_timer = Some(current);
                    }
                }
                Ok(None) => {}
                Err(error) => {
                    tracing::warn!(target: "broca.store_actor", %error, "sign-in timer could not be rebuilt");
                    self.account_limit_timer = self.read_again_at(&error).map(|at| TimedPause {
                        resume_not_before_ms: wake.max(at),
                        ..expected
                    });
                }
            }
        }
    }

    /// When a pause whose read failed with `error` is read again; `None` when that can't help.
    fn read_again_at(&self, error: &PartReadError) -> Option<u64> {
        matches!(error, PartReadError::Transient(_))
            .then(|| (self.now_ms)().saturating_add(READ_AGAIN_MS))
    }

    /// Keeps a timer for `pause`, whose wake couldn't read what it needs, when a later try can. That
    /// try reads everything again: the turn never goes on from this hint alone.
    fn wake_again(&mut self, pause: TimedPause, error: PartReadError) -> String {
        self.account_limit_timer = self.read_again_at(&error).map(|at| TimedPause {
            resume_not_before_ms: at,
            ..pause
        });
        error.into()
    }

    /// Leaves the run `run_id`, whose wake was refused for the moment, paused for another try.
    /// `false` when the tries went on for as long as a missing helper is waited for, counted as
    /// for a queued send: the refusal ends the run then.
    pub(super) fn retry_account_limit(&mut self, run_id: &RunId) -> bool {
        let earlier = self
            .account_limit_retry
            .take()
            .filter(|retry| retry.run_id == *run_id);
        let earlier = earlier.as_ref().map(|retry| &retry.helper);
        let next = queued_send_wait::MissingHelper::after(earlier, (self.now_ms)(), None);
        let Some(helper) = next else {
            return false;
        };
        self.ask_for_network(&helper);
        self.account_limit_retry = Some(WakeRetry {
            run_id: run_id.clone(),
            helper,
        });
        true
    }

    pub(super) async fn wake_account_limit(&mut self, expected: TimedPause) -> Result<(), String> {
        if self.inert_run() || self.terminal_held() || self.freeze_keeps_run() {
            self.account_limit_timer = None;
            return Ok(());
        }
        if self.run.is_some()
            || self.stopping
            || self.stop_alls.hold_runs()
            || self
                .registry
                .as_ref()
                .is_some_and(|registry| registry.is_stopping())
        {
            return Ok(());
        }
        self.account_limit_timer = None;
        if expected.sign_in {
            let current = match self.current_sign_in().await {
                Ok(Some(current)) => current,
                Ok(None) => return Ok(()),
                Err(error) => return Err(self.wake_again(expected, error)),
            };
            if current.run_id != expected.run_id || current.pause_seq != expected.pause_seq {
                return Ok(());
            }
            if (self.now_ms)() < expected.resume_not_before_ms {
                self.account_limit_timer = Some(expected);
                return Ok(());
            }
            let run = self.session.operations().run.as_ref();
            let start = match self.recovery_start(run.expect("current sign-in pause")) {
                Ok(start) => start,
                Err(error) => return Err(self.wake_again(expected, error)),
            };
            let mode = self.sign_in_recheck_mode().await;
            self.start_run(start, None, None, mode).await;
            if let Some(active) = self.run.as_mut() {
                active.preserve_auth_pause = true;
            }
            return Ok(());
        }
        let pause = match self.current_account_limit().await {
            Ok(Some(pause)) => pause,
            Ok(None) => return Ok(()),
            Err(error) => return Err(self.wake_again(expected, error)),
        };
        let paid = self
            .session
            .operations()
            .run
            .as_ref()
            .is_some_and(crate::paid_key::recovering);
        let matches = pause == expected
            || (paid && pause.run_id == expected.run_id && pause.pause_seq == expected.pause_seq);
        if !matches
            || (self.now_ms)()
                < pause
                    .resume_not_before_ms
                    .max(expected.resume_not_before_ms)
            || self
                .registry
                .as_ref()
                .is_some_and(|registry| !registry.restart_resume_ready())
        {
            self.account_limit_timer = Some(pause);
            return Ok(());
        }
        let run = self
            .session
            .operations()
            .run
            .as_ref()
            .expect("the pause owns the latest run");
        // A resumed run's warming is read from its start, as for every resume.
        let resumed = match self.recovery_start(run) {
            Ok(start) => self.resume_run(start).await,
            Err(error) => Err(error),
        };
        let (class, message) = match resumed {
            Ok(()) => {
                if let Some(active) = self.run.as_mut() {
                    active.account_limit_resume = true;
                }
                return Ok(());
            }
            Err(PartReadError::Transient(error)) => {
                if self.retry_account_limit(&pause.run_id) {
                    self.account_limit_timer = Some(pause);
                    return Ok(());
                }
                (ErrorClass::Transient, error)
            }
            Err(PartReadError::Damaged(error)) => {
                (ErrorClass::Permanent, run_start::cannot_go_on(&error))
            }
        };
        self.refuse_account_limit_resume(&pause.run_id, class, message)
            .await?;
        self.drain().await;
        Ok(())
    }

    /// The session's sign-in pause as its records hold it now. The error says whether the same read
    /// can succeed later.
    pub(super) async fn current_sign_in(&self) -> Result<Option<TimedPause>, PartReadError> {
        let Some(run) = self.session.operations().run.as_ref().filter(|run| {
            run.finished.is_none()
                && run.cancel.is_none()
                && run.resolution() == Resolution::Paused(PauseReason::AuthRequired)
        }) else {
            return Ok(None);
        };
        let pause = self
            .session
            .newest_pause(&run.run_id)
            .await
            .map_err(|error| PartReadError::session(&error))?;
        Ok(pause
            .filter(|(_, pause)| pause.reason == PauseReason::AuthRequired)
            .map(|(pause_seq, _)| TimedPause {
                run_id: RunId(run.run_id.clone()),
                pause_seq,
                resume_not_before_ms: 0,
                sign_in: true,
            }))
    }

    /// Ends the session's run that has waited for a sign-in longer than one is waited for, as the
    /// run loop ends it at a resume. `false` when it waits for none or may still wait.
    pub(super) async fn end_stale_sign_in(&mut self) -> Result<bool, String> {
        if self.inert_run() {
            return Ok(false);
        }
        let Some(run) = self.session.operations().run.as_ref().filter(|run| {
            run.finished.is_none()
                && run.cancel.is_none()
                && run.resolution() == Resolution::Paused(PauseReason::AuthRequired)
        }) else {
            return Ok(false);
        };
        let run_id = RunId(run.run_id.clone());
        let now = (self.now_ms)();
        let stale = self
            .session
            .newest_pause(&run_id.0)
            .await
            .map_err(|error| format!("{error:?}"))?
            .filter(|(_, pause)| pause.reason == PauseReason::AuthRequired)
            .and_then(|(_, pause)| pause.ts_ms)
            .and_then(|paused_at| {
                broca_session_loop::run::stale_sign_in_error(run, None, paused_at, now)
            });
        let Some((error, days)) = stale else {
            return Ok(false);
        };
        let held = self.executor.provider_held_lifecycle();
        let facts = broca_session_loop::run::open_run_facts(&self.session, &self.parts)
            .await
            .inspect_err(|error| {
                tracing::warn!(run_id = %run_id.0, ?error, "read the paused run's facts");
            })
            .ok();
        broca_session_loop::run::end_run_with_error(
            &mut self.durable(),
            facts,
            &run_id.0,
            RunFinishReason::Interrupted,
            &error,
            now,
            held.as_deref(),
        )
        .await
        .map_err(|error| format!("{error:?}"))?;
        tracing::info!(
            target: "accounts",
            run_id = %run_id.0,
            session = %self.key.session,
            days,
            "ended a sign-in pause older than 14 days when its session opened"
        );
        self.release_finished_budget(&run_id).await;
        self.bill_owed().await;
        Ok(true)
    }

    pub(super) async fn sign_in_recheck_mode(&mut self) -> StoreRunMode {
        let pause = match self.current_sign_in().await {
            Ok(Some(pause)) => pause,
            Ok(None) => return StoreRunMode::Resume,
            Err(error) => {
                tracing::warn!(target: "broca.store_actor", %error, "sign-in pause re-check could not read its durable boundary");
                return StoreRunMode::Resume;
            }
        };
        if self.sign_in_in_flight.as_ref().is_some_and(|reserved| {
            reserved.run_id == pause.run_id && reserved.pause_seq == pause.pause_seq
        }) {
            return StoreRunMode::Resume;
        }
        let ask = match &self.sign_in_check {
            Some(check)
                if check.pause.run_id == pause.run_id
                    && check.pause.pause_seq == pause.pause_seq =>
            {
                check.may_ask((self.now_ms)())
            }
            _ => true,
        };
        if ask {
            self.sign_in_in_flight = Some(pause);
            StoreRunMode::RecheckSignIn
        } else {
            StoreRunMode::Resume
        }
    }

    pub(super) async fn finish_sign_in_check(
        &mut self,
        outcome: Option<broca_session_loop::account_move::SignInOutcome>,
    ) {
        use broca_session_loop::account_move::SignInOutcome;
        let reservation = self.sign_in_in_flight.take();
        if reservation.is_none() && outcome.is_none() {
            return;
        }
        let Ok(Some(pause)) = self.current_sign_in().await else {
            return;
        };
        if let Some(outcome) = outcome {
            self.sign_in_check = Some(SignInCheck {
                pause,
                outcome,
                failed_checks: 0,
                retry_not_before_ms: 0,
            });
        } else if reservation.as_ref().is_some_and(|reserved| {
            reserved.run_id == pause.run_id && reserved.pause_seq == pause.pause_seq
        }) {
            if let Some(check) = &mut self.sign_in_check {
                if check.pause.run_id == pause.run_id
                    && check.pause.pause_seq == pause.pause_seq
                    && matches!(
                        check.outcome,
                        SignInOutcome::Hold {
                            until_ms: Some(_),
                            ..
                        }
                    )
                {
                    // Keep routing's hold when admission fails, no question can be sent, or
                    // an offered credential is refused locally. Back off from 30 seconds to
                    // at most ten minutes without recording a new routing answer.
                    check.failed_checks = check.failed_checks.saturating_add(1);
                    let delay = (30_000u64 << (check.failed_checks - 1).min(5)).min(600_000);
                    check.retry_not_before_ms = (self.now_ms)().saturating_add(delay);
                }
            }
        }
    }

    /// Reports the session's run to diagnostics when it opens in a pause that somebody can end.
    /// Only here can a pause from before this process started be reported: its record was written
    /// before this process began observing the session's records.
    pub(super) async fn report_open_pause(&self) {
        if self.inert_run() {
            return;
        }
        match crate::run_outcomes::paused_at_open(&self.session).await {
            Ok(Some(paused)) => crate::diagnostics::RUN_OUTCOMES.record(paused),
            Ok(None) => {}
            Err(error) => {
                tracing::warn!(target: "broca.store_actor", %error, "a paused run could not be reported to diagnostics")
            }
        }
    }

    /// Whether the session's run waits for a sign-in and goes on by itself when that is back.
    pub(super) fn waits_for_sign_in(&self) -> bool {
        self.is_kept_chat()
            && !self.inert_run()
            && !self.harness_frozen()
            && !self.terminal_held()
            && self.session.operations().run.as_ref().is_some_and(|run| {
                run.finished.is_none()
                    && run.cancel.is_none()
                    && run.paused == Some(PauseReason::AuthRequired)
            })
    }

    /// Whether this is a person's chat, which is kept and backed up. Nobody sends the message of
    /// its paused run again, so the run goes on by itself. The caller of any other session does
    /// send again, or has started its work anew elsewhere since: such a run that went on by itself
    /// days later would do the work twice.
    fn is_kept_chat(&self) -> bool {
        self.storage_class() == broca_records::session_storage::StorageClass::Durable
    }

    /// Has the paused run's sign-in looked at again, now that the usable sign-ins changed.
    /// Routing is asked again too, unless it named a time: it may have another account by now.
    pub(super) fn owe_sign_in_look(&mut self) {
        use broca_session_loop::account_move::SignInOutcome;
        if self.inert_run() {
            return;
        }
        self.sign_in_check
            .take_if(|check| !matches!(check.outcome, SignInOutcome::Hold { .. }));
        self.sign_in_open_owed = true;
        self.sign_in_open_deadline =
            Some(tokio::time::Instant::now() + std::time::Duration::from_secs(120));
    }

    /// Looks whether the run paused for sign-in can go on, once after the session opened and once
    /// after each change of the usable sign-ins: on another account that routing offers, or in a
    /// kept chat on its own sign-in when that works again. Otherwise it stays paused, with nothing
    /// written.
    pub(super) async fn probe_sign_in(&mut self) {
        // It stays owed while no run may go on, however long that takes.
        if !self.sign_in_open_owed || self.stop_alls.hold_runs() {
            return;
        }
        if self.inert_run()
            || self.terminal_held()
            || self.harness_frozen()
            || self
                .sign_in_open_deadline
                .is_none_or(|deadline| tokio::time::Instant::now() >= deadline)
        {
            self.sign_in_open_owed = false;
            self.sign_in_open_deadline = None;
            return;
        }
        if self.run.is_some()
            || self.stopping
            || self.is_accepting_drain()
            || self
                .registry
                .as_ref()
                .is_some_and(|registry| !registry.restart_resume_ready() || registry.is_stopping())
        {
            return;
        }
        self.sign_in_open_owed = false;
        let deadline = self.sign_in_open_deadline.take();
        let Some(run) =
            self.session.operations().run.as_ref().filter(|run| {
                run.finished.is_none() && run.paused == Some(PauseReason::AuthRequired)
            })
        else {
            return;
        };
        // The pause stays in memory once it was read, so the question below finds it there.
        let start = match self.current_sign_in().await {
            Ok(_) => self.recovery_start(run),
            Err(error) => Err(error),
        };
        let start = match start {
            Ok(start) => start,
            Err(PartReadError::Transient(error)) => {
                tracing::debug!(target: "broca.store_actor", %error, "sign-in probe waits for its turn to be readable");
                self.sign_in_open_owed = true;
                self.sign_in_open_deadline = deadline;
                return;
            }
            Err(error) => {
                tracing::warn!(target: "broca.store_actor", %error, "sign-in probe could not read its frozen start");
                return;
            }
        };
        let goes_on = self.is_kept_chat();
        // Elsewhere only an account that routing chose can be moved off. It may not have been
        // readable as the session opened, so this is checked here, too.
        if !goes_on && !crate::store_open::recovery::sign_in_move_routed(run, &self.parts) {
            return;
        }
        let mode = match self.sign_in_recheck_mode().await {
            StoreRunMode::RecheckSignIn => StoreRunMode::ProbeSignIn { goes_on },
            // Routing isn't asked again yet, which leaves the run's own sign-in to look at.
            StoreRunMode::Resume if goes_on => StoreRunMode::Resume,
            _ => return,
        };
        self.start_run(start, None, None, mode).await;
        if let Some(active) = self.run.as_mut() {
            active.preserve_auth_pause = true;
        }
    }

    /// Ends a timed account-limit resume that could not continue. `class` is the failure's own
    /// class, so a dependency that was briefly unavailable is reported as transient rather than
    /// as a fault that sending again would meet.
    pub(super) async fn refuse_account_limit_resume(
        &mut self,
        run_id: &RunId,
        class: ErrorClass,
        message: String,
    ) -> Result<(), String> {
        if !self
            .session
            .operations()
            .run
            .as_ref()
            .is_some_and(|run| run.run_id == run_id.0 && run.finished.is_none())
        {
            return Ok(());
        }
        let error = ProviderError {
            class,
            message,
            provider_code: Some("account_limit_resume_refused".into()),
            status: None,
            retry_after_secs: None,
            cause: None,
            provider_subcode: None,
            refusal: None,
            resets_at_ms: None,
            resets_at_source: None,
            limit_window: None,
            account_ref: None,
            credential_id: None,
            affordable_max_tokens: None,
            provider_details: None,
            account_continue: None,
            media_failure: None,
            pool_reset: None,
        };
        self.write_direct_end(
            run_id,
            crate::spend_card::terminal::Origin::AccountLimit,
            &error,
        )
        .await
        .map_err(|error| format!("{error:?}"))?;
        self.release_finished_budget(run_id).await;
        self.bill_owed().await;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::super::tests::{bind, deployment, executor, triple, ADDR};
    use super::*;
    use broca_session_loop::parts::MemoryParts;
    use broca_session_store::backend::{MemoryBackend, SessionAddr};
    use std::sync::atomic::{AtomicU64, Ordering};

    /// The ten minutes of tries belong to one run. What an earlier run used of them doesn't count
    /// for the next one, which also starts with the short wait again.
    #[tokio::test]
    async fn each_run_gets_its_own_ten_minutes_of_tries() {
        let backend: &'static MemoryBackend = Box::leak(Box::default());
        let address = SessionAddr(ADDR.into());
        let session = Session::create(backend, address, triple(), &deployment(), false)
            .await
            .unwrap();
        let mut actor = StoreActor::new(
            bind(),
            session,
            Arc::new(executor(Vec::new(), None)),
            Box::new(SharedParts::new(Box::new(MemoryParts::default()))),
        );
        let now = Arc::new(AtomicU64::new(1_000));
        let clock = now.clone();
        actor.now_ms = Arc::new(move || clock.load(Ordering::SeqCst));
        let (first, second) = (RunId("r1".into()), RunId("r2".into()));
        // Asks at the next time the run is to be tried again.
        let try_again = |actor: &mut StoreActor<&'static MemoryBackend>, run: &RunId| {
            let next = actor.account_limit_retry.as_ref().unwrap().not_before_ms();
            now.store(next, Ordering::SeqCst);
            actor.retry_account_limit(run)
        };
        assert!(actor.retry_account_limit(&first));
        for _ in 0..10 {
            assert!(try_again(&mut actor, &first));
        }

        let began = now.load(Ordering::SeqCst);
        assert!(actor.retry_account_limit(&second));
        let retry = actor.account_limit_retry.as_ref().unwrap();
        assert_eq!(retry.not_before_ms(), began + 2_000);
        while try_again(&mut actor, &second) {}
        // 62 seconds of short waits, then a minute each.
        assert_eq!(now.load(Ordering::SeqCst), began + 602_000);
    }
}

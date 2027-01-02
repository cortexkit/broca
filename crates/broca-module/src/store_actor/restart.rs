//! Restart-paused runs wait for dependency registration, then continue under their original id.
//! A run whose pause is older than [`RESTART_RESUME_WINDOW_MS`] is not continued: it ends
//! Interrupted.

use super::*;
use broca_core::clock::SleepAwareInstant;
use broca_session_loop::restart_timing::RestartTiming;

/// How long after a run paused for a restart broca still continues it by itself.
///
/// A computer that is off at night, over a weekend or for a holiday restarts broca hours or days
/// after it paused its runs, and every chat goes on by itself then, as a run that a crash cut
/// does. The limit is the one a sign-in is waited for: a run older than that ends Interrupted,
/// and its caller decides whether to send again.
const RESTART_RESUME_WINDOW_MS: u64 = broca_session_loop::run::SIGN_IN_WAIT_LIMIT_MS;
const DAY_MS: u64 = 24 * 60 * 60 * 1000;

/// The wait before a continuation that was refused for the moment is tried again: it doubles from
/// the first to the longest. The pause's age still ends the tries at [`RESTART_RESUME_WINDOW_MS`].
const FIRST_RETRY: std::time::Duration = std::time::Duration::from_secs(2);
const LONGEST_RETRY: std::time::Duration = std::time::Duration::from_secs(60);

/// The next try of a restart pause whose continuation was refused for the moment. The wait for it
/// counts the time that the computer sleeps: whatever stood in the way, such as a locked vault, can
/// be over by then.
#[derive(Default)]
pub(super) struct Retry {
    at: Option<SleepAwareInstant>,
    waited: Option<std::time::Duration>,
}

impl Retry {
    pub(super) fn at(&self) -> Option<SleepAwareInstant> {
        self.at
    }

    pub(super) fn disarm(&mut self) {
        self.at = None;
    }

    pub(super) fn later(&mut self) {
        let wait = self
            .waited
            .map_or(FIRST_RETRY, |waited| (waited * 2).min(LONGEST_RETRY));
        self.waited = Some(wait);
        self.at = Some(SleepAwareInstant::now() + wait);
    }
}

pub(super) fn warn_resume_failed(error: &str) {
    tracing::warn!(target: "lifecycle", %error, "restart resume recovery failed");
}

/// Whether a restart pause written at `paused_at_ms` is too old at `now_ms` to continue. A
/// pause that records no time has an unknown age, and an unknown age is not a recent one: the
/// run loop always records the time, so only a record it didn't write lacks it.
fn restart_pause_expired(paused_at_ms: Option<u64>, now_ms: u64) -> bool {
    paused_at_ms.is_none_or(|at| now_ms.saturating_sub(at) > RESTART_RESUME_WINDOW_MS)
}

impl<B: SessionBackend + Send + Sync + 'static> StoreActor<B> {
    /// Recovers the session's unfinished work on opening it, before any command:
    /// - A running run is sealed without calling the model, unless it has a cancel pending. The
    ///   actor owns the session while a run runs, and a graceful stop ends or pauses it, so a
    ///   running run left on open was left by a process that ended without doing either. The
    ///   seal finishes a recorded submit, pauses it for the restart when it can continue safely,
    ///   or seals it `Interrupted`, including when a call's outcome is unknown
    ///   (`broca_session_loop::seal`);
    /// - a running run with a cancel pending resumes so the cancel can end it;
    /// - a run whose last step ended it naturally, with only its end lost, resumes, which writes
    ///   just that end;
    /// - with no unfinished run, the first queued send drains.
    ///
    /// A held run parks until a late result resumes its original batch, even with an interrupt
    /// queued behind it. After dependency routes are ready, a routed sign-in pause gets one probe
    /// that may ask routing and move on an offer, but never resumes the old account. Other
    /// sign-in pauses wait for their retry, and one older than a sign-in is waited for ends
    /// (`end_stale_sign_in`). A queued interrupt ends a paused run now
    /// (`end_paused`). A restart pause resumes after routes register. An account-limit pause
    /// or a spend-limit pause rebuilds its timer from its durable evidence. None of these moves a
    /// run that a freeze keeps: each checks that for itself, because a command, a timer or a run's
    /// end can also ask for it later.
    pub(super) async fn recover(&mut self) {
        if self.terminal_held() {
            return;
        }
        self.close_saved_held_releases();
        self.bill_owed().await;
        self.bill_recorded_idle_warms().await;
        if self.has_unsettled_spending_pause()
            && self
                .unfinished_run()
                .is_some_and(|run| run.cancel.is_none())
        {
            if self.runnable_pause_interrupt().await {
                return self.end_paused().await;
            }
            // Opening a wait written by a newer version only needs to end it. In particular,
            // disabled spending options may prevent dispatch but cannot keep this wait alive.
            self.arm_spend_limit(true).await;
            self.wake_spend_limit().await;
            return;
        }
        if self.inert_run() {
            if self.marked_run_owes_end() || self.runnable_pause_interrupt().await {
                self.end_paused().await;
                self.run_current_to_end().await;
            }
            return;
        }
        if self.park_held().await {
            return;
        }
        if self.runnable_pause_interrupt().await {
            return self.end_paused().await;
        }
        let frozen = self.harness_frozen();
        let operations = self.session.operations();
        let Some(run) = operations.run.as_ref().filter(|run| run.finished.is_none()) else {
            return self.drain().await;
        };
        if crate::paid_key::recovering(run) && run.paused.is_none() {
            return self.retry_restart_resume().await;
        }
        if run.paused == Some(broca_protocol::PauseReason::Restart) && run.cancel.is_none() {
            return self.retry_restart_resume().await;
        }
        let mode = match recovery_mode(operations) {
            Some(mode) => mode,
            None => {
                if run.paused == Some(broca_protocol::PauseReason::AccountLimit) {
                    self.arm_account_limit().await;
                    return;
                }
                if matches!(
                    run.paused,
                    Some(
                        broca_protocol::PauseReason::SpendLimit
                            | broca_protocol::PauseReason::SpendCheck
                    )
                ) {
                    self.arm_spend_limit(true).await;
                    return;
                }
                if run.paused == Some(broca_protocol::PauseReason::AuthRequired) {
                    let routed = crate::store_open::recovery::sign_in_move_routed(run, &self.parts);
                    // The end needs neither an account nor the run's dependencies.
                    if !self.freeze_keeps_run() {
                        match self.end_stale_sign_in().await {
                            Ok(true) => return self.drain().await,
                            Ok(false) => {}
                            Err(error) => tracing::warn!(
                                target: "broca.store_actor",
                                session = %self.key.session,
                                %error,
                                "a sign-in pause that may be too old could not be ended",
                            ),
                        }
                    }
                    // The boot sweep skips the same pauses (`recovery::recovery_owed`).
                    if !routed && !self.waits_for_sign_in() {
                        return;
                    }
                    self.sign_in_open_owed = true;
                    self.sign_in_open_deadline.get_or_insert_with(|| {
                        tokio::time::Instant::now() + std::time::Duration::from_secs(120)
                    });
                    self.probe_sign_in().await;
                    return;
                }
                if !matches!(run.paused, Some(broca_protocol::PauseReason::AuthRequired)) {
                    tracing::warn!(
                        target: "broca.store_actor",
                        session = %self.key.session,
                        run_id = %run.run_id,
                        paused = ?run.paused,
                        "an unfinished run is left as it is: recovering it isn't built for the new storage yet",
                    );
                }
                return;
            }
        };
        match self.recovery_start(run) {
            Ok(start) => {
                if super::harness_freeze::recovery_stops_now(run) {
                    let cancel = CancellationToken::new();
                    cancel.cancel();
                    self.start_run_under(start, None, None, mode, cancel).await;
                    if frozen {
                        self.run_current_to_end().await;
                    }
                } else {
                    self.start_run(start, None, None, mode).await;
                }
                // A crash orphan is sealed before any command is taken, so no caller sees it as
                // running; the seal sends nothing, so it ends at once. One it paused for the
                // restart continues as any restart pause does.
                if matches!(mode, StoreRunMode::Seal(_)) {
                    self.run_current_to_end().await;
                    // An interrupt queued before the crash ends the paused run, and the seal's own
                    // end already started that ending (`finish_run`). Its pause still stands here
                    // until the ending is written, but nothing is left to recover.
                    let paused = self.run.is_none()
                        && self.session.operations().run.as_ref().is_some_and(|run| {
                            run.finished.is_none()
                                && run.paused == Some(broca_protocol::PauseReason::Restart)
                        });
                    if paused {
                        return Box::pin(self.recover()).await;
                    }
                }
            }
            Err(error) => tracing::error!(
                target: "broca.store_actor",
                session = %self.key.session,
                run_id = %run.run_id,
                error = %error,
                "the unfinished run's start could not be read back to recover it",
            ),
        }
    }

    /// Continues the restart-paused run, if there is one, and logs why when that failed.
    pub(super) async fn retry_restart_resume(&mut self) {
        self.restart_retry.at = None;
        if self.terminal_held() {
            return;
        }
        if let Err(error) = Box::pin(self.resume_restart_pause()).await {
            warn_resume_failed(&error);
        }
    }

    pub(super) fn restart_resumes_ready(&self) -> bool {
        self.registry
            .as_ref()
            .is_some_and(|registry| registry.restart_resume_ready())
    }

    /// Whether the run stopped by the restart goes on or has ended, so callers no longer wait for
    /// it. It goes on once its `Resumed` record is written. Its next step, which clears the
    /// pause, can be an hour away: tool calls the restart kept from being sent go out first.
    pub(super) fn restart_wait_over(&self) -> bool {
        self.restart_continued
            || self.session.operations().run.as_ref().is_some_and(|run| {
                run.paused != Some(broca_protocol::PauseReason::Restart) || run.finished.is_some()
            })
    }

    /// Whether a send that would start a run on this idle session waits in the queue instead.
    pub(super) fn holds_queue(&self) -> bool {
        #[cfg(all(debug_assertions, feature = "test-clock"))]
        if held_for_test(&self.key.session) {
            return true;
        }
        self.leaves_runs_for_later() || self.terminal_held()
    }

    /// Whether this session starts no new run just now: the module finishes its work before a
    /// restart, or everything the session runs is being stopped. A send that would start one is
    /// kept in the queue whole, with the plan and the scope that only its run records.
    pub(super) fn leaves_runs_for_later(&self) -> bool {
        self.is_accepting_drain() || self.stop_alls.hold_runs()
    }

    /// Whether the module finishes its work before a restart, and this session leaves new runs and
    /// model steps to the next process. A completion's session doesn't: its caller waits for it.
    pub(super) fn is_accepting_drain(&self) -> bool {
        self.module_is_draining() && !crate::completion_session::is_completion_session(&self.key)
    }

    /// Whether the module finishes its work before a restart, whatever this session does meanwhile.
    pub(super) fn module_is_draining(&self) -> bool {
        self.registry
            .as_ref()
            .is_some_and(|registry| registry.is_accepting_drain())
    }

    pub(super) fn finish_restart_waiters(&mut self, result: Result<RestartRecovery, String>) {
        self.restart_admitting = false;
        for reply in std::mem::take(&mut self.restart_waiters) {
            let _ = reply.send(result.clone());
        }
    }

    pub(super) fn restart_stopping(&self) -> bool {
        self.stopping
            || self.seal.is_cancelled()
            || self
                .registry
                .as_ref()
                .is_some_and(crate::registry::RegistryHandle::is_stopping)
    }

    pub(super) fn restart_recovery(&self) -> RestartRecovery {
        if self.restart_continued {
            RestartRecovery::Continued
        } else {
            RestartRecovery::NotResumed
        }
    }

    pub(super) async fn resume_restart_pause(&mut self) -> Result<RestartRecovery, String> {
        if self.terminal_held() {
            return Err(crate::spend_card::terminal::REFUSAL.to_owned());
        }
        if self.run.is_none()
            && !self.is_accepting_drain()
            && (self.marked_run_owes_end() || self.runnable_pause_interrupt().await)
        {
            self.end_paused().await;
            return Ok(RestartRecovery::NotResumed);
        }
        if self.inert_run() {
            return Ok(RestartRecovery::NotResumed);
        }
        if self.freeze_keeps_run() || self.run.is_some() || self.is_accepting_drain() {
            return Ok(self.restart_recovery());
        }
        let Some(run) = self.session.operations().run.as_ref().filter(|run| {
            run.finished.is_none()
                && (run.paused == Some(broca_protocol::PauseReason::Restart)
                    || (run.paused.is_none() && crate::paid_key::recovering(run)))
        }) else {
            return Ok(self.restart_recovery());
        };
        let cancelled = run.cancel.is_some();
        let run_id = RunId(run.run_id.clone());
        let timing = RestartTiming::new(&self.key, &run_id.0, !cancelled);
        let started = timing.start();
        let prepared = self.recovery_start(run);
        timing.finish("frozen_run_request", started);
        // An old pause ends here whether or not the run's dependencies have registered: it
        // needs none of them. A cancelled run skips this and ends Cancelled below, as its
        // caller asked.
        if !cancelled && !crate::paid_key::recovering(run) {
            let paused_at_ms = match timing
                .measure("restart_pause_read", self.restart_paused_at_ms(&run_id.0))
                .await
            {
                Ok(paused_at_ms) => paused_at_ms,
                Err(error) => {
                    if matches!(error, PartReadError::Transient(_)) {
                        self.restart_retry.later();
                    }
                    return Err(error.into());
                }
            };
            let now_ms = (self.now_ms)();
            if restart_pause_expired(paused_at_ms, now_ms) {
                let message = match paused_at_ms {
                    Some(at) => format!(
                        "the run paused for a restart {} days ago; a pause is continued for {} days",
                        now_ms.saturating_sub(at) / DAY_MS,
                        RESTART_RESUME_WINDOW_MS / DAY_MS
                    ),
                    None => "the run's restart pause records no time, so its age is unknown".into(),
                };
                self.end_restart_interrupted(&run_id, "restart_resume_expired", message, false)
                    .await?;
                Box::pin(self.drain()).await;
                return Ok(RestartRecovery::NotResumed);
            }
        }
        if !cancelled && !self.restart_resumes_ready() {
            if crate::paid_key::recovering(run) {
                self.restart_retry.later();
            }
            return Ok(RestartRecovery::PendingRoutes);
        }
        if !cancelled && self.stop_alls.hold_runs() {
            self.stop_alls.defer_restart();
            return Ok(RestartRecovery::NotResumed);
        }
        if self.restart_stopping() {
            return Err("shutdown interrupted restart admission".into());
        }
        let start = match prepared {
            Ok(start) => start,
            Err(error) => {
                if cancelled {
                    return Err(error.into());
                }
                return self.restart_not_prepared(&run_id, error).await;
            }
        };
        if cancelled {
            let cancel = CancellationToken::new();
            cancel.cancel();
            self.start_run_under(start, None, None, StoreRunMode::Resume, cancel)
                .await;
            return Ok(RestartRecovery::NotResumed);
        }
        self.restart_admitting = true;
        self.restart_continued = false;
        match self.resume_run(start).await {
            Ok(()) => Ok(RestartRecovery::NotResumed),
            Err(error) => {
                self.finish_restart_waiters(Ok(RestartRecovery::NotResumed));
                self.restart_not_prepared(&run_id, error).await
            }
        }
    }

    /// The restart-paused run `run_id` couldn't be prepared to go on. It is tried again when that
    /// may pass, such as a storage key that hasn't loaded, and ends when it can't.
    async fn restart_not_prepared(
        &mut self,
        run_id: &RunId,
        error: PartReadError,
    ) -> Result<RestartRecovery, String> {
        if self.inert_run() {
            return Ok(RestartRecovery::NotResumed);
        }
        match error {
            PartReadError::Transient(error) => {
                self.restart_retry.later();
                warn_resume_failed(&error);
            }
            PartReadError::Damaged(error) => {
                self.end_restart_refused(run_id, run_start::cannot_go_on(&error), false)
                    .await?;
                Box::pin(self.drain()).await;
            }
        }
        Ok(RestartRecovery::NotResumed)
    }

    /// When the session's unfinished run `run_id` paused for a restart, read from its pause
    /// record. `None` when that record carries no time.
    async fn restart_paused_at_ms(&self, run_id: &str) -> Result<Option<u64>, PartReadError> {
        self.session
            .newest_pause(run_id)
            .await
            .map_err(|error| PartReadError::session(&error))?
            .filter(|(_, pause)| pause.reason == broca_protocol::PauseReason::Restart)
            .map(|(_, pause)| pause.ts_ms)
            .ok_or_else(|| PartReadError::Damaged("restart pause has no pause record".into()))
    }

    /// Ends a run whose restart resume was refused: Interrupted, with `restart_resume_refused`.
    pub(super) async fn end_restart_refused(
        &mut self,
        run_id: &RunId,
        message: String,
        recorded_resume: bool,
    ) -> Result<(), String> {
        self.end_restart_interrupted(run_id, "restart_resume_refused", message, recorded_resume)
            .await
    }

    /// Ends a restart-paused run Interrupted without continuing it, under `code`: the resume
    /// was refused, or the pause is too old to continue.
    async fn end_restart_interrupted(
        &mut self,
        run_id: &RunId,
        code: &str,
        message: String,
        recorded_resume: bool,
    ) -> Result<(), String> {
        let error = broca_protocol::ProviderError {
            class: broca_protocol::ErrorClass::Permanent,
            message,
            provider_code: Some(code.into()),
            provider_details: None,
            cause: None,
            provider_subcode: None,
            refusal: None,
            status: None,
            retry_after_secs: None,
            resets_at_ms: None,
            resets_at_source: None,
            limit_window: None,
            account_ref: None,
            credential_id: None,
            affordable_max_tokens: None,
            account_continue: None,
            media_failure: None,
            pool_reset: None,
        };
        let paused = if self.executor.spending_cards().is_none() {
            crate::spend_card::current(&self.session, &run_id.0).await
        } else {
            None
        };
        self.write_direct_end(
            run_id,
            crate::spend_card::terminal::Origin::Restart { recorded_resume },
            &error,
        )
        .await
        .map_err(|error| format!("seal refused restart resume: {error:?}"))?;
        if paused.is_some() {
            self.ended_spend_pause = paused;
        }
        self.release_finished_budget(run_id).await;
        // A turn is billed as its task ends, and here it can end without one.
        self.bill_owed().await;
        tracing::info!(target: "lifecycle", run_id = %run_id.0,
            session = %broca_core::session_addr(&self.key), outcome = "interrupted", code,
            "restart-paused run not continued; sealed interrupted");
        Ok(())
    }
}

/// Whether a test holds the queue of `session`: a file of that name lies in the folder
/// `BROCA_TEST_HELD_QUEUES`. The contract's test kit asks for an idle session whose sends wait, which
/// broca otherwise has only while it shuts down.
#[cfg(all(debug_assertions, feature = "test-clock"))]
fn held_for_test(session: &str) -> bool {
    std::env::var_os("BROCA_TEST_HELD_QUEUES")
        .is_some_and(|folder| std::path::Path::new(&folder).join(session).exists())
}

/// Keeps what the stopped run of `session` writes, its end included, from being stored while a file
/// of that name lies in the folder `BROCA_TEST_HELD_ENDS`. A test makes a turn this way that doesn't
/// end in time when it is stopped.
#[cfg(all(debug_assertions, feature = "test-clock"))]
pub(super) async fn end_held_for_test(session: &str) {
    let Some(folder) = std::env::var_os("BROCA_TEST_HELD_ENDS") else {
        return;
    };
    let file = std::path::Path::new(&folder).join(session);
    while file.exists() {
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
}

#[cfg(test)]
mod tests {
    use super::{restart_pause_expired, RESTART_RESUME_WINDOW_MS};

    #[test]
    fn a_restart_pause_expires_after_the_window_and_when_its_time_is_unknown() {
        let paused_at = 1_000_000;
        assert!(!restart_pause_expired(Some(paused_at), paused_at));
        assert!(!restart_pause_expired(
            Some(paused_at),
            paused_at + RESTART_RESUME_WINDOW_MS
        ));
        assert!(restart_pause_expired(
            Some(paused_at),
            paused_at + RESTART_RESUME_WINDOW_MS + 1
        ));
        // A clock that reads earlier than the pause gives no age to exceed the window.
        assert!(!restart_pause_expired(Some(paused_at), paused_at - 1));
        assert!(restart_pause_expired(None, paused_at));
    }
}

#[cfg(all(test, feature = "test-clock"))]
mod wake_tests {
    use super::*;

    /// The wait before the next try of a refused continuation goes on while the computer sleeps.
    #[tokio::test(start_paused = true)]
    async fn a_refused_continuation_is_due_after_a_sleep() {
        let mut retry = Retry::default();
        for _ in 0..8 {
            retry.later();
        }
        let due = retry.at().unwrap();
        assert!(due > SleepAwareInstant::now());
        broca_core::clock::pretend_sleep(LONGEST_RETRY);
        assert!(due <= SleepAwareInstant::now());
    }
}

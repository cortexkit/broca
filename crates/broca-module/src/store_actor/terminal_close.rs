use super::StoreActor;
use crate::spend_card::terminal::{self, Attempt, Class, EndInputs, Origin, Outcome, Question};
use broca_protocol::{ProviderError, RunFinishReason, RunId};
use broca_session_loop::run::{self, LoopError};
use broca_session_loop::Writer;
use broca_session_store::backend::SessionBackend;

impl<B: SessionBackend + Send + Sync + 'static> StoreActor<B> {
    /// An unavailable withdrawal store refused the entire start. Preserve the
    /// ordinary refusal path for both direct and queued sends, not a local retry
    /// of an end whose start does not exist. Keep actual append errors intact.
    pub(super) fn classify_unstarted_terminal(
        &mut self,
        run: &RunId,
        end: &mut Result<crate::executor::StoreRunEnd, tokio::task::JoinError>,
    ) {
        if self.terminal_spending.unstarted(run) == Some(Outcome::Refused(Class::Transient)) {
            if let Ok(end) = end {
                end.result = Err(crate::executor::StoreRunError::Admission(
                    broca_core::RunError::Transient(terminal::REFUSAL.into()),
                ));
            }
        }
    }

    /// A hold is scoped to the current run, even when a possibly written terminal appears in
    /// the in-memory session state. It must not affect a later run.
    pub(super) fn terminal_held(&self) -> bool {
        self.current_pending_terminal()
            || self
                .session
                .operations()
                .run
                .as_ref()
                .is_some_and(|run| self.terminal_spending.outcome(&run.run_id).is_some())
    }

    /// The latest run's end was refused before any of it reached the log, and waits for its next
    /// try. What the session holds in memory is then what the log says, so it can be read.
    pub(super) fn terminal_unwritten(&self) -> bool {
        let run = self.session.operations().run.as_ref();
        run.and_then(|run| self.terminal_spending.outcome(&run.run_id))
            .is_some_and(|outcome| outcome != Outcome::Uncertain)
    }

    pub(super) fn terminal_quarantined(&self, run: &str) -> bool {
        self.terminal_spending.outcome(run) == Some(Outcome::Uncertain)
    }

    pub(super) fn current_terminal_quarantined(&self) -> bool {
        self.session
            .operations()
            .run
            .as_ref()
            .is_some_and(|run| self.terminal_quarantined(&run.run_id))
    }

    /// Stops the finishing pass before it can try another end or re-arm a wake for this run.
    pub(super) async fn finish_held_terminal(&mut self, run: &RunId, retry: bool) -> bool {
        let Some(outcome) = self.terminal_spending.outcome(&run.0) else {
            return false;
        };
        self.schedule_terminal_retry(run);
        self.account_limit_retry = None;
        self.account_limit_timer = None;
        self.spend_limit_timer = None;
        if self.restart_admitting {
            self.finish_restart_waiters(Err(terminal::REFUSAL.to_owned()));
        }
        // A successful session append can still fail verification for the card. Do not lose
        // normal bookkeeping in that case, or trust session state left by a failed append.
        if outcome == Outcome::Uncertain
            && !self.session.poisoned()
            && (!retry || (!self.session.unsynced() && self.ended(run)))
        {
            self.release_finished_budget(run).await;
            self.bill_owed().await;
        }
        true
    }

    /// Ends the latest run whose loop stopped without writing an end. Sending it again would
    /// meet the same fault, so the end carries a permanent `runner_error`.
    pub(super) async fn end_failed_run(&mut self, run_id: &RunId, message: String) {
        let error = ProviderError {
            class: broca_protocol::ErrorClass::Permanent,
            message,
            provider_code: Some("runner_error".into()),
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
        self.record_terminal_error(run_id, &error).await;
    }

    pub(super) async fn record_terminal_error(&mut self, run_id: &RunId, error: &ProviderError) {
        let paused = if self.executor.spending_cards().is_none() {
            crate::spend_card::current(&self.session, &run_id.0).await
        } else {
            None
        };
        if let Err(error) = self
            .write_direct_end(run_id, Origin::FailedRun, error)
            .await
        {
            self.log_failed_end(run_id, &error);
        } else if paused.is_some() {
            self.ended_spend_pause = paused;
        }
    }

    fn log_failed_end(&self, run: &RunId, error: &LoopError) {
        if self.terminal_spending.outcome(&run.0).is_some() {
            tracing::error!(target: "broca.store_actor", "a spending terminal could not be written");
        } else {
            tracing::error!(
                target: "broca.store_actor",
                session = %self.key.session,
                run_id = %run.0,
                ?error,
                "the end of a run whose loop failed could not be written",
            );
        }
    }

    /// Captures the question before calling a close-out helper. Only the helper knows the
    /// terminal's batch and position, so it still has to write through RunAppends.
    pub(super) async fn write_direct_end(
        &mut self,
        run_id: &RunId,
        origin: Origin,
        error: &ProviderError,
    ) -> Result<(), LoopError> {
        if self.pending_terminal(&run_id.0) {
            return Err(LoopError::Session(terminal::refusal()));
        }
        let result = self.try_direct_end(run_id, origin, error).await;
        self.schedule_terminal_retry(run_id);
        result
    }

    async fn try_direct_end(
        &mut self,
        run_id: &RunId,
        origin: Origin,
        error: &ProviderError,
    ) -> Result<(), LoopError> {
        if self.terminal_spending.blocked(&run_id.0) {
            return Err(LoopError::Session(terminal::refusal()));
        }
        self.terminal_spending.begin_dispatch();
        let controller = self
            .executor
            .spending_cards()
            .filter(|_| !self.budget_disputed(run_id));
        let decision = if controller.is_some() {
            self.terminal_spending.capture(&self.session, run_id).await
        } else {
            None
        };
        let end = EndInputs {
            run: run_id.clone(),
            reason: match origin {
                Origin::FailedRun => RunFinishReason::Error,
                Origin::Restart { .. } | Origin::AccountLimit => RunFinishReason::Interrupted,
                Origin::Loop => unreachable!("a loop end is not a direct close-out"),
            },
            interrupt_reason: (origin != Origin::FailedRun).then(|| "runner_crash".into()),
            error: Some(error),
        };
        if let Some((question, Some(class))) = decision {
            return Err(self.refuse_direct(origin, &end, question, class));
        }
        let question = decision.map(|(question, _)| question);
        let now = (self.now_ms)();
        let held = self.executor.provider_held_lifecycle();
        let facts = run::open_run_facts(&self.session, &self.parts)
            .await
            .inspect_err(|error| {
                if question.is_some() {
                    tracing::warn!("could not read facts for a spending terminal");
                } else if origin == Origin::FailedRun {
                    tracing::warn!(run_id = %run_id.0, ?error, "read the failed run's facts");
                } else {
                    tracing::warn!(run_id = %run_id.0, ?error, "read the refused run's facts");
                }
            })
            .ok();
        let storage_class = self.storage_class();
        let terminal = controller.map(|controller| terminal::Writer {
            controller,
            storage_class,
            state: &mut self.terminal_spending,
            carried: question.clone().map(|question| terminal::Context {
                run: run_id.clone(),
                origin,
                question,
            }),
        });
        let pending = broca_session_loop::PendingMedia::default();
        let parts = self.parts.clone();
        let mut appends = crate::store_media::RunAppends {
            session: &mut self.session,
            tool_media: &pending,
            index: &mut self.media,
            parts: &parts,
            restart_continued: None,
            ended_spend_pause: None,
            terminal,
            start_by: None,
        };
        let mut writer = broca_session_loop::durable::Durable {
            writer: &mut appends,
            parts: &mut self.parts,
            store: self.storage.as_ref(),
            media: None,
        };
        let result = if let Origin::Restart { recorded_resume } = origin {
            run::end_restart_resume_refused(
                &mut writer,
                facts,
                &run_id.0,
                error,
                now,
                !recorded_resume,
                held.as_deref(),
            )
            .await
        } else {
            run::end_run_with_error_and_interrupt_reason(
                &mut writer,
                facts,
                &run_id.0,
                end.reason,
                error,
                now,
                end.interrupt_reason.clone(),
                held.as_deref(),
            )
            .await
        };
        match (result, question) {
            (Err(error), Some(question)) => {
                if self.terminal_spending.blocked(&run_id.0) {
                    // The writer has already classified the attempt, including failures for
                    // which it cannot prove that the log was untouched.
                    tracing::warn!("a spending terminal did not pass the writer checks");
                    return Err(LoopError::Session(terminal::refusal()));
                }
                let class = match &error {
                    LoopError::Session(error) => Class::for_error(error),
                    _ => Class::Permanent,
                };
                Err(self.refuse_direct(origin, &end, question, class))
            }
            (result, _) => result.map(|_| ()),
        }
    }

    fn refuse_direct(
        &mut self,
        origin: Origin,
        end: &EndInputs<&ProviderError>,
        question: Question,
        class: Class,
    ) -> LoopError {
        tracing::warn!("a spending terminal was refused before reaching the writer");
        let error = end.error.map(|error| {
            serde_json::to_value(error)
                .expect("a provider error is serializable")
                .into()
        });
        self.terminal_spending.record(
            Attempt {
                origin,
                end: EndInputs {
                    run: end.run.clone(),
                    reason: end.reason,
                    interrupt_reason: end.interrupt_reason.clone(),
                    error,
                },
                question,
            },
            Outcome::Refused(class),
        );
        LoopError::Session(terminal::refusal())
    }
}

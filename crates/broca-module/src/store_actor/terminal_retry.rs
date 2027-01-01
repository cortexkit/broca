//! A refused spending terminal stays local to the run that reached it. The actor owns the
//! deadline and the append; the run task rebuilds the close-out and can wait for cleanup.

use super::{restart, ActiveRun, StoreActor};
use crate::actor::CancelOutcome;
use crate::executor::{StoreRunEnd, StoreRunError};
use crate::spend_card::terminal::{self, Attempt, Class, Context, Origin, Outcome};
use broca_core::clock::SleepAwareInstant;
use broca_protocol::RunId;
use broca_records::record::RunCancelAt;
use broca_session_loop::run::{self, Finished, LoopError};
use broca_session_loop::shared::ActorWriter;
use broca_session_store::backend::SessionBackend;
use broca_session_store::record::{CancelPoint, CancelRequest, Record};

pub(super) async fn wait(at: Option<SleepAwareInstant>) {
    match at {
        Some(at) => broca_core::clock::sleep_until(at).await,
        None => std::future::pending().await,
    }
}

pub(super) struct Pending {
    attempt: Attempt,
    retry: restart::Retry,
}

impl Pending {
    fn new(attempt: Attempt) -> Self {
        Self {
            attempt,
            retry: restart::Retry::default(),
        }
    }
}

impl<B: SessionBackend + Send + Sync + 'static> StoreActor<B> {
    pub(super) fn pending_terminal(&self, run: &str) -> bool {
        self.terminal_retry
            .as_ref()
            .is_some_and(|pending| pending.attempt.end.run.0 == run && self.current_unfinished(run))
    }

    pub(super) fn current_pending_terminal(&self) -> bool {
        self.terminal_retry
            .as_ref()
            .is_some_and(|pending| self.current_unfinished(&pending.attempt.end.run.0))
    }

    fn current_unfinished(&self, run: &str) -> bool {
        self.unfinished_run()
            .is_some_and(|current| current.run_id == run)
    }

    pub(super) fn terminal_retry_at(&mut self) -> Option<SleepAwareInstant> {
        if !self.current_pending_terminal() {
            self.terminal_retry = None;
        }
        self.terminal_retry
            .as_ref()
            .and_then(|pending| pending.retry.at())
    }

    pub(super) fn schedule_terminal_retry(&mut self, run: &RunId) {
        let transient = self.terminal_spending.disposition.as_ref().filter(|d| {
            d.attempt.end.run == *run
                && matches!(
                    d.outcome,
                    Outcome::Refused(Class::Transient) | Outcome::NotWritten(Class::Transient)
                )
        });
        if let Some(disposition) = transient.filter(|_| self.current_unfinished(&run.0)) {
            let pending = self
                .terminal_retry
                .get_or_insert_with(|| Pending::new(disposition.attempt.clone()));
            if pending.attempt.end.run != *run {
                *pending = Pending::new(disposition.attempt.clone());
            }
            // A direct close-out and its enclosing finishing pass can both see the refusal.
            // Only a new refusal or a completed attempt advances the backoff.
            if pending.retry.at().is_none() {
                pending.attempt.question = disposition.attempt.question.clone();
                pending.retry.later();
            }
            self.account_limit_retry = None;
            self.account_limit_timer = None;
            self.spend_limit_timer = None;
        } else if self
            .terminal_retry
            .as_ref()
            .is_some_and(|p| p.attempt.end.run == *run)
        {
            self.terminal_retry = None;
        }
    }

    pub(super) async fn retry_terminal(&mut self) {
        if self.run.is_some() || !self.current_pending_terminal() {
            return;
        }
        let pending = self
            .terminal_retry
            .as_mut()
            .expect("a current terminal is pending");
        pending.retry.disarm();
        let mut attempt = pending.attempt.clone();
        let run = attempt.end.run.clone();
        self.terminal_spending.begin_dispatch();
        match self.terminal_spending.capture(&self.session, &run).await {
            Some((question, None)) => attempt.question = question,
            Some((question, Some(class))) => {
                attempt.question = question;
                self.terminal_retry_refused(attempt, class);
                return;
            }
            None => {
                self.terminal_retry_refused(attempt, Class::Permanent);
                return;
            }
        }
        self.spawn_terminal_retry(attempt);
    }

    fn terminal_retry_refused(&mut self, attempt: Attempt, class: Class) {
        tracing::warn!("a spending terminal retry was refused before reaching the writer");
        let run = attempt.end.run.clone();
        self.terminal_spending
            .record(attempt, Outcome::Refused(class));
        self.schedule_terminal_retry(&run);
    }

    fn spawn_terminal_retry(&mut self, attempt: Attempt) {
        let run_id = attempt.end.run.clone();
        let context = Context {
            run: run_id.clone(),
            origin: attempt.origin,
            question: attempt.question.clone(),
        };
        let (writer, link) = ActorWriter::new(&self.session, None);
        let writer = writer.with_spend_resume_marks(self.executor.spending_cards().is_some());
        let parts = Box::new(self.parts.clone());
        let held = self.executor.provider_held_lifecycle();
        let now_ms = (self.now_ms)();
        let done = tokio::spawn(broca_session_store::metrics::accounted(async move {
            let result = rebuild(writer, parts.as_ref(), attempt, now_ms, held.as_deref())
                .await
                .map_err(StoreRunError::Loop);
            StoreRunEnd { parts, result }
        }));
        self.run = Some(ActiveRun {
            folder_permit: None,
            restart_from_seq: None,
            cancelling_pause: None,
            resume_pending: false,
            one_shot: self.one_shot_runs.contains(&run_id),
            account_limit_resume: false,
            account_attempt: None,
            preserve_auth_pause: false,
            run_id,
            link,
            writer_gone: false,
            cancel: Default::default(),
            admitting: None,
            deferred_spending: None,
            list_wait: None,
            started: true,
            history_reconcile: None,
            submission: None,
            start_by: None,
            selected_start: None,
            done,
            step: Default::default(),
            tool_media: Default::default(),
            warming: None,
            window: Default::default(),
            steer_yields: tokio::sync::watch::channel(Default::default()).0,
            seal: broca_core::ShutdownSeal::stop_only(),
            terminal_retry: Some(context),
        });
    }

    /// A failed read in the task can precede its first append. Treat it as a refusal rather
    /// than letting the ordinary task finishing path choose a different terminal.
    pub(super) fn classify_terminal_retry(
        &mut self,
        active: &ActiveRun,
        result: &Result<StoreRunEnd, tokio::task::JoinError>,
    ) {
        let Some(context) = active.terminal_retry.as_ref() else {
            return;
        };
        if self.terminal_spending.blocked(&context.run.0) {
            return;
        }
        if !self.current_unfinished(&context.run.0) {
            self.terminal_retry = None;
            return;
        }
        let Some(pending) = self.terminal_retry.as_ref() else {
            return;
        };
        let class = match result {
            Ok(StoreRunEnd {
                result: Err(StoreRunError::Loop(LoopError::Session(error))),
                ..
            }) => Class::for_error(error),
            _ => Class::Permanent,
        };
        let mut attempt = pending.attempt.clone();
        attempt.question = context.question.clone();
        self.terminal_retry_refused(attempt, class);
    }

    fn retained_terminal(&self) -> Option<&Attempt> {
        let disposition = self.terminal_spending.disposition.as_ref()?;
        let attempt = &disposition.attempt;
        (matches!(
            disposition.outcome,
            Outcome::Refused(Class::Permanent) | Outcome::NotWritten(Class::Permanent)
        ) && self.current_unfinished(&attempt.end.run.0)
            && attempt.question.retained_pause().is_some())
        .then_some(attempt)
    }

    pub(super) fn terminal_waits_for_retry(&self) -> bool {
        self.current_pending_terminal() || self.retained_terminal().is_some()
    }

    pub(super) async fn try_retained_terminal(&mut self) {
        if self.run.is_none() && !self.current_pending_terminal() {
            if let Some(attempt) = self.retained_terminal().cloned() {
                self.terminal_retry = Some(Pending::new(attempt));
                self.retry_terminal().await;
            }
        }
    }

    /// A Stop can make cancellation durable without replacing the terminal that got here first.
    pub(super) async fn stop_pending_terminal(
        &mut self,
        run: &RunId,
        at: RunCancelAt,
        reason: Option<&str>,
    ) -> Option<CancelOutcome> {
        let pending = self.pending_terminal(&run.0);
        let retained = self.run.is_none()
            && self
                .retained_terminal()
                .is_some_and(|attempt| attempt.end.run == *run);
        if !pending && !retained {
            return None;
        }
        if self.unfinished_run().is_some_and(|current| {
            current.cancel.is_none() || (current.cancel_reason.is_none() && reason.is_some())
        }) {
            let at = match at {
                RunCancelAt::Now => CancelPoint::Now,
                RunCancelAt::StepBoundary => CancelPoint::StepBoundary,
            };
            if self
                .append_own(Record::CancelRequest(CancelRequest {
                    run_id: run.0.clone(),
                    at,
                    reason: reason.map(str::to_owned),
                }))
                .await
                .is_err()
            {
                return Some(CancelOutcome::Error(terminal::REFUSAL.to_owned()));
            }
        }
        if retained && !pending {
            self.try_retained_terminal().await;
        }
        Some(CancelOutcome::Ack)
    }
}

async fn rebuild(
    mut writer: ActorWriter,
    parts: &dyn broca_session_loop::parts::Parts,
    attempt: Attempt,
    now_ms: u64,
    held: Option<&dyn broca_core::tool_plane::ProviderHeldLifecycle>,
) -> Result<Finished, LoopError> {
    let facts = match run::open_run_facts(&writer, parts).await {
        Ok(facts) => Some(facts),
        Err(error) if attempt.origin == Origin::Loop => return Err(error),
        Err(_) => {
            tracing::warn!("could not read facts for a direct spending terminal retry");
            None
        }
    };
    run::end_refused_terminal(
        &mut writer,
        facts,
        &attempt.end.run.0,
        run::RefusedTerminal {
            reason: attempt.end.reason,
            interrupt_reason: attempt.end.interrupt_reason,
            error: attempt.end.error,
            retained_pause: attempt.question.retained_pause().cloned(),
            record_resume: matches!(
                attempt.origin,
                Origin::Restart {
                    recorded_resume: false
                }
            ),
        },
        now_ms,
        held,
    )
    .await
}

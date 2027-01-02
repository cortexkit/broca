use super::{next_wake, StoreActor, Timer};
use crate::executor::{same_waiting_limit, AdmissionRepeat, RunExecutor, WaitingAdmission};
use broca_protocol::{BindIdentity, PauseReason, RunId, SpendLimitReached};
use broca_session_loop::spend_limit::{
    RepeatedDecline, RepeatedHold, StepRepeat, WaitingStepQuestion,
};
use broca_session_store::backend::SessionBackend;
use broca_session_store::record::{Pause, SpendLimitQuestion};
use std::sync::Arc;
use tokio::sync::oneshot;
use tokio_util::sync::CancellationToken;

const REPEATS_WAITING_QUESTIONS: bool = true;
const TEN_MINUTES_MS: u64 = 10 * 60_000;

#[cfg(all(test, feature = "test-clock"))]
tokio::task_local! {
    pub(in super::super) static REPEAT_IN_TEST: ();
}

fn enabled() -> bool {
    #[cfg(all(test, feature = "test-clock"))]
    if REPEAT_IN_TEST.try_with(|_| ()).is_ok() {
        return true;
    }
    #[cfg(all(debug_assertions, feature = "test-hooks"))]
    if std::env::var_os("BROCA_TEST_HOOKS_REPEAT_QUESTION_V1").as_deref() == Some("1".as_ref()) {
        return true;
    }
    REPEATS_WAITING_QUESTIONS
}

#[derive(Clone)]
enum Question {
    Tracker(WaitingStepQuestion),
    Routing(Arc<WaitingAdmission>),
}

pub(super) struct Repeat {
    question: Question,
    started_ms: u64,
    due_ms: u64,
    reset_ms: u64,
    baseline: SpendLimitReached,
    stop: CancellationToken,
    pending: Option<oneshot::Receiver<Answer>>,
    decline: Option<RepeatedDecline>,
}

impl Timer {
    pub(super) fn stop_repeat(&mut self) {
        if let Some(repeat) = self.repeat.take() {
            repeat.stop.cancel();
        }
    }
}

fn next_repeat(started: u64, now: u64, has_card: bool) -> u64 {
    let first_ten = now.saturating_sub(started) < TEN_MINUTES_MS;
    now.saturating_add(match (has_card, first_ten) {
        (true, true) => 2_000,
        (true, false) | (false, true) => 10_000,
        (false, false) => super::RECHECK_MS,
    })
}

pub(in super::super) struct Answer {
    run: RunId,
    seq: u64,
    outcome: Outcome,
}

enum Outcome {
    Same,
    Unanswered,
    Changed,
    Declined(RepeatedDecline),
    TrackerHold(RepeatedHold),
    RoutingGrant(RoutingGrant),
}

struct RoutingGrant {
    executor: Arc<dyn RunExecutor>,
    id: Option<String>,
    stop: CancellationToken,
}

impl RoutingGrant {
    fn release(&mut self) {
        if let Some(id) = self.id.take() {
            let executor = self.executor.clone();
            tokio::spawn(async move { executor.release_model_admission(&id).await });
        }
    }
}

impl Drop for RoutingGrant {
    fn drop(&mut self) {
        if self.stop.is_cancelled() {
            self.release();
        }
    }
}

impl Question {
    async fn ask(
        self,
        stop: CancellationToken,
        executor: Arc<dyn RunExecutor>,
        session: BindIdentity,
        baseline: SpendLimitReached,
    ) -> Outcome {
        match self {
            Self::Tracker(step) => match step.ask(stop).await {
                StepRepeat::Limited(next) if same_waiting_limit(&baseline, &next) => Outcome::Same,
                StepRepeat::Limited(_) | StepRepeat::Changed => Outcome::Changed,
                StepRepeat::Unanswered => Outcome::Unanswered,
                StepRepeat::Allowed(hold) => Outcome::TrackerHold(hold),
                StepRepeat::Declined(decline) => Outcome::Declined(decline),
            },
            Self::Routing(question) => match executor
                .repeat_waiting_admission(&session, &question, &stop)
                .await
            {
                AdmissionRepeat::Unanswered => Outcome::Unanswered,
                AdmissionRepeat::SameLimit => Outcome::Same,
                AdmissionRepeat::Changed => Outcome::Changed,
                AdmissionRepeat::Declined(refusal) => Outcome::Declined(RepeatedDecline::Routing {
                    params: question.saved.params_json(),
                    refusal,
                }),
                AdmissionRepeat::Granted => Outcome::RoutingGrant(RoutingGrant {
                    executor,
                    id: Some(question.saved.params.admission_id.clone()),
                    stop,
                }),
            },
        }
    }
}

pub(in super::super) async fn repeat_answer(timer: &mut Option<Timer>) -> Option<Answer> {
    match timer
        .as_mut()
        .and_then(|timer| timer.repeat.as_mut())
        .and_then(|repeat| repeat.pending.as_mut())
    {
        Some(answer) => answer.await.ok(),
        None => std::future::pending().await,
    }
}

impl<B: SessionBackend + Send + Sync + 'static> StoreActor<B> {
    pub(super) fn arm_waiting_repeat(&mut self, timer: &mut Timer, now: u64, pause: &Pause) {
        // Even a process with linked billing turned off must not probe a run whose durable
        // payer is the parent. Only the ordinary wake can ask for fresh permission.
        if !enabled()
            || self
                .session
                .operations
                .owner
                .billing_binding()
                .is_some_and(|binding| binding.billed_to_parent())
        {
            return;
        }
        let same_pause = |previous: &Timer| {
            previous.run_id == timer.run_id && previous.pause_seq == timer.pause_seq
        };
        let Some(limit) = pause.spend_limit.as_deref() else {
            return;
        };
        // A wake can see a card taken back without writing a replacement pause.
        // Use the answer the turn saw, but keep the original pause's age.
        let latest = self
            .spend_limit_timer
            .as_ref()
            .filter(|previous| same_pause(previous))
            .and_then(|_| self.live_spend_limit());
        let baseline = latest.unwrap_or_else(|| limit.detail.clone());
        let Some(question) = self.waiting_question(pause, &baseline) else {
            return;
        };
        let reset = baseline.limit.resets_at_ms;
        let reset_ms = if reset > now { reset } else { u64::MAX };
        if let Some(previous) = self
            .spend_limit_timer
            .as_mut()
            .filter(|previous| same_pause(previous))
        {
            if let Some(mut repeat) = previous.repeat.take() {
                repeat.reset_ms = reset_ms;
                if repeat.baseline.card_id != baseline.card_id {
                    repeat.due_ms = next_repeat(repeat.started_ms, now, baseline.card_id.is_some());
                }
                repeat.baseline = baseline;
                // A wake can update the saved debit without moving the pause. Reuse its
                // late-reply state only as long as it is still the exact same question.
                if !matches!((&repeat.question, &question), (Question::Tracker(old), Question::Tracker(new)) if old.same_debit(new))
                {
                    repeat.question = question;
                }
                timer.repeat = Some(repeat);
                return;
            }
        }
        // The pause keeps its original timestamp even if the Tracker opens a replacement card.
        let started_ms = pause.ts_ms.unwrap_or(now).min(now);
        timer.repeat = Some(Repeat {
            question,
            started_ms,
            due_ms: next_repeat(started_ms, now, baseline.card_id.is_some()),
            reset_ms,
            baseline,
            stop: CancellationToken::new(),
            pending: None,
            decline: None,
        });
    }

    fn waiting_question(&self, pause: &Pause, baseline: &SpendLimitReached) -> Option<Question> {
        let run = self.unfinished_run()?;
        if crate::paid_key::recovering(run) {
            return None;
        }
        let limit = pause.spend_limit.as_deref()?;
        let config = broca_session_loop::run::run_config_of_run(run, &self.parts).ok()?;
        let question = match limit.question {
            SpendLimitQuestion::BudgetOwner => {
                let selection = config.auth_selection.as_ref()?;
                let credential = selection
                    .resolved_credential_id
                    .as_ref()
                    .unwrap_or(&selection.credential_id);
                let question = run.step_spend_question().filter(|question| {
                    question.run_id() == run.run_id
                        && question.step_id() == run.completed_steps.saturating_add(1)
                        && question.wire_request_id() == limit.request_id
                        && question.credential_id() == credential
                })?;
                let budget = self.spend_budget.as_ref()?.budget.clone();
                Question::Tracker(WaitingStepQuestion::new(budget, question.clone())?)
            }
            SpendLimitQuestion::RoutingAdmission => {
                let start = run.start.as_ref()?;
                let saved = pause
                    .validated_routing_admission_for_start(start, &config.frozen_render_config)
                    .ok()??;
                if saved.params.decision_id != start.route_decision_id
                    || saved.params.service_tier.as_deref().is_some_and(|tier| {
                        tier != broca_protocol::frozen_service_tier(&config.frozen_render_config)
                    })
                {
                    return None;
                }
                let started_scope = start
                    .scope
                    .as_ref()
                    .map(|value| serde_json::from_value(value.clone()))
                    .transpose()
                    .ok()?;
                let scope = self.ownership().ok()?.scope;
                Question::Routing(Arc::new(WaitingAdmission {
                    saved,
                    started_scope,
                    scope,
                    baseline: baseline.clone(),
                }))
            }
            _ => return None,
        };
        Some(question)
    }

    pub(in super::super) fn has_waiting_repeat(&self) -> bool {
        self.spend_limit_timer
            .as_ref()
            .is_some_and(|timer| timer.repeat.is_some())
    }

    pub(in super::super) fn stop_waiting_repeat(&mut self) {
        if let Some(timer) = self.spend_limit_timer.as_mut() {
            timer.stop_repeat();
        }
    }

    pub(in super::super) fn spend_event_deadline(&self) -> Option<u64> {
        let wake = self.spend_deadline()?;
        if !self.has_waiting_repeat() {
            return Some(wake);
        }
        if self.inert_run() || self.terminal_held() || self.harness_frozen() {
            return None;
        }
        let repeat = self.spend_limit_timer.as_ref()?.repeat.as_ref()?;
        // The repeat is bounded by the owner call's deadline. Let the reply settle before a
        // regular wake can ask the same question; otherwise a late grant can race that wake.
        repeat.pending.is_none().then_some(wake.min(repeat.due_ms))
    }

    pub(in super::super) async fn spend_timer_due(&mut self) {
        let now = (self.now_ms)();
        if self.spend_event_deadline().is_none_or(|due| due > now) {
            return;
        }
        let timer = self
            .spend_limit_timer
            .as_mut()
            .expect("there is a spending deadline");
        if let Some(reset) = timer
            .repeat
            .as_ref()
            .map(|repeat| repeat.reset_ms)
            .filter(|reset| *reset <= now)
        {
            timer.wake_ms = timer.wake_ms.min(reset);
        }
        if let Some(repeat) = timer.repeat.as_mut().filter(|repeat| {
            repeat.due_ms <= now && repeat.due_ms <= timer.wake_ms && now < repeat.reset_ms
        }) {
            let (send, receive) = oneshot::channel();
            let run = timer.run_id.clone();
            let seq = timer
                .pause_seq
                .expect("a repeated question names its pause");
            let question = repeat.question.clone();
            let baseline = repeat.baseline.clone();
            let stop = repeat.stop.clone();
            let executor = self.executor.clone();
            let session = self.key.clone();
            repeat.pending = Some(receive);
            tokio::spawn(async move {
                if !send.is_closed() {
                    let outcome = question.ask(stop, executor, session, baseline).await;
                    let _ = send.send(Answer { run, seq, outcome });
                }
            });
        } else {
            self.wake_spend_limit().await;
        }
    }

    pub(in super::super) fn take_repeat_answer(&mut self, answer: Option<Answer>) {
        let now = (self.now_ms)();
        let current = answer.as_ref().is_some_and(|answer| {
            self.unfinished_run().is_some_and(|run| {
                run.run_id == answer.run.0
                    && run.paused == Some(PauseReason::SpendLimit)
                    && run.cancel.is_none()
            })
        });
        let Some(timer) = self.spend_limit_timer.as_mut() else {
            return;
        };
        let Some(repeat) = timer.repeat.as_mut() else {
            return;
        };
        repeat.pending = None;
        repeat.due_ms = next_repeat(repeat.started_ms, now, repeat.baseline.card_id.is_some());
        let Some(Answer { run, seq, outcome }) = answer else {
            return;
        };
        if !current || timer.run_id != run || timer.pause_seq != Some(seq) {
            match outcome {
                Outcome::TrackerHold(hold) => hold.discard(),
                Outcome::RoutingGrant(mut grant) => grant.release(),
                _ => {}
            }
            return;
        }
        match outcome {
            Outcome::Same => timer.wake_ms = next_wake(now, repeat.reset_ms).min(repeat.reset_ms),
            Outcome::Unanswered => (),
            Outcome::Changed => timer.wake_ms = now,
            Outcome::Declined(decline) => {
                repeat.decline = Some(decline);
                timer.wake_ms = now;
            }
            Outcome::TrackerHold(hold) => {
                hold.accept();
                timer.wake_ms = now;
            }
            Outcome::RoutingGrant(mut grant) => {
                // The ordinary terminal path releases the admission named by this pause.
                grant.id = None;
                timer.wake_ms = now;
            }
        }
    }

    pub(super) fn stage_waiting_decline(&mut self) {
        let Some(timer) = self.spend_limit_timer.as_mut() else {
            return;
        };
        let Some((seq, tracked)) = timer.pause_seq.zip(
            self.spend_budget
                .as_ref()
                .filter(|tracked| tracked.run_id == timer.run_id),
        ) else {
            return;
        };
        if let Some(decline) = timer
            .repeat
            .as_mut()
            .and_then(|repeat| repeat.decline.take())
        {
            tracked.budget.stage_repeated_decline(seq, decline);
        }
    }

    pub(in super::super) fn clear_waiting_decline(&self) {
        if let Some(tracked) = &self.spend_budget {
            tracked.budget.clear_repeated_decline();
        }
    }
}

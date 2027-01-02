//! Admission at the first request boundary of a step in a following run.

use broca_session_store::{
    fold::operations::Operations,
    record::{
        AccountQuestion, ModelChange, ModelChangePhase, ModelFollow, ModelMoment, PartKind, Record,
        RunSettings,
    },
    session::SessionError,
};
use cortexkit_role_llm_runner::head_selection::PlanModel;
use serde_json::Value;
use tokio_util::sync::CancellationToken;

use crate::{parts::Parts, run::Admission};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Choice {
    pub run_id: String,
    pub generation: u64,
    pub step_id: u64,
    pub attempt: u32,
    pub selected: PlanModel,
    pub caller: ModelFollow,
}

impl Choice {
    /// Reads only the in-memory fold. In particular, a next-run choice does not
    /// look up the refresh, start a quote, or read setup parts.
    pub(crate) fn at_step(operations: &Operations, step_id: u64, attempt: u32) -> Option<Self> {
        let run = operations.run.as_ref()?;
        let plan = operations.plan.as_ref()?;
        if run.finished.is_some()
            || run.cancel.is_some()
            || run.completed_steps + 1 != step_id
            || run.model_wait.as_ref()?.from != ModelMoment::NextStep
            || !operations.model_selection_waits(plan.selection.as_ref())
            || run.model_change().is_some_and(|change| {
                change.phase != ModelChangePhase::Asked
                    && change.generation >= plan.accepted_generation
            })
        {
            return None;
        }
        let caller = run.start.as_ref()?.model_follow.as_deref()?.clone();
        let selected = serde_json::from_value(plan.selection.as_ref()?.clone()).ok()?;
        Some(Self {
            run_id: run.run_id.clone(),
            generation: plan.accepted_generation,
            step_id,
            attempt,
            selected,
            caller,
        })
    }

    fn current(&self, operations: &Operations) -> bool {
        Self::at_step(operations, self.step_id, self.attempt).as_ref() == Some(self)
    }

    pub(crate) fn record(&self, phase: ModelChangePhase, at_ms: u64) -> ModelChange {
        ModelChange {
            run_id: self.run_id.clone(),
            generation: self.generation,
            phase,
            step_id: self.step_id,
            attempt: self.attempt,
            at_ms,
            question: None,
            settings: None,
            causes: Vec::new(),
        }
    }
}

#[derive(Clone)]
pub(crate) struct Stop {
    pub cancel: CancellationToken,
    pub stop: CancellationToken,
    pub drain: Option<CancellationToken>,
}

impl Stop {
    pub fn requested(&self) -> bool {
        self.cancel.is_cancelled()
            || self.stop.is_cancelled()
            || self
                .drain
                .as_ref()
                .is_some_and(CancellationToken::is_cancelled)
    }
}

/// A checked grant still needs a durable settings installation before any
/// request can be sent on its provider.
pub struct Granted<P> {
    pub provider: P,
    pub admission: Admission,
    pub valid_until_ms: Option<u64>,
    pub budget: Option<std::sync::Arc<crate::spend_limit::RunBudget>>,
}

/// Local prompt facts for the ordinary first-request price estimator.
pub struct Quote<'a> {
    pub conversation: &'a broca_session_store::fold::conversation::Conversation,
    pub operations: &'a Operations,
    pub compaction: Option<std::sync::Arc<broca_core::compaction_v2::session::Session>>,
}

/// A former placement recovered while the trial model may have already sent.
pub struct Retirement<'a> {
    pub run_id: &'a str,
    pub admission_id: &'a str,
    pub auth: &'a Value,
    pub used: bool,
    pub event_id: &'a str,
}

/// Only an explicit grant can install new settings. Preparation must not ask
/// for an account; replay must use the exact question, never negotiate it anew.
#[async_trait::async_trait]
pub trait Service<P>: Send + Sync {
    /// An unavailable service neither consumes the choice nor writes an Asked.
    /// A question that is already durable bypasses this check and is replayed.
    async fn ready_to_ask(&self, _choice: &Choice) -> bool {
        true
    }

    async fn question(
        &self,
        choice: &Choice,
        running: &Admission,
        quote: Quote<'_>,
    ) -> Result<AccountQuestion, Vec<Value>>;
    async fn replay(
        &self,
        choice: &Choice,
        question: &AccountQuestion,
        running: &Admission,
    ) -> Result<Granted<P>, Vec<Value>>;
    async fn release(&self, question: &AccountQuestion);

    /// An Ask with no stored answer can still have an unused reservation.
    async fn release_unanswered(&self, asked: &ModelChange) {
        if let Some(question) = asked.question.as_deref() {
            self.release(question).await;
        }
    }

    /// Ask for the same model again without reusing its earlier placement.
    async fn return_question(
        &self,
        running: &Admission,
        quote: Quote<'_>,
    ) -> Result<AccountQuestion, Vec<Value>>;

    /// Release a placement that has not started. A started placement ends
    /// through the attempt report lane instead, behind its last attempt.
    async fn release_selection(&self, _selection: &broca_records::record::AuthSelection) {}

    async fn release_recovered(&self, _retired: Retirement<'_>) {}
}

/// The actor checks the generation and Stop under the same writer that puts
/// the render part and syncs Sending. A stale grant must leave no setup part.
#[doc(hidden)]
pub struct Sending {
    pub choice: Choice,
    pub asked: ModelChange,
    pub settings: RunSettings,
    pub render: Value,
    pub valid_until_ms: Option<u64>,
    pub(crate) stop: Stop,
    pub now_ms: u64,
}

pub(crate) async fn ask<W: crate::Writer, P>(
    writer: &mut W,
    service: &dyn Service<P>,
    choice: &Choice,
    running: &Admission,
    stop: &Stop,
    now_ms: &(dyn Fn() -> u64 + Sync),
    compaction: Option<std::sync::Arc<broca_core::compaction_v2::session::Session>>,
) -> Result<Option<(ModelChange, Granted<P>)>, crate::run::LoopError> {
    let existing = writer
        .operations()
        .run
        .as_ref()
        .and_then(|run| run.model_change())
        .filter(|r| r.phase == ModelChangePhase::Asked)
        .cloned();
    let asked = match existing {
        Some(asked)
            if asked.generation == choice.generation
                && asked.step_id == choice.step_id
                && asked.attempt == choice.attempt =>
        {
            asked
        }
        Some(asked) => {
            // The question may have an approval even when its reply was lost.
            drop_question(writer, service, &asked, now_ms()).await?;
            return Ok(None);
        }
        None => {
            if !service.ready_to_ask(choice).await || stop.requested() {
                return Ok(None);
            }
            let quote = Quote {
                conversation: writer.conversation(),
                operations: writer.operations(),
                compaction,
            };
            let Ok(question) = service.question(choice, running, quote).await else {
                return Ok(None);
            };
            let mut asked = choice.record(ModelChangePhase::Asked, now_ms());
            asked.question = Some(Box::new(question));
            let written = writer
                .append_with(
                    &mut |_, operations, _| {
                        (!stop.requested() && choice.current(operations))
                            .then(|| Record::ModelChange(Box::new(asked.clone())))
                            .into_iter()
                            .collect()
                    },
                    true,
                )
                .await?;
            if written.is_empty() {
                return Ok(None);
            }
            asked
        }
    };
    if stop.requested() {
        drop_question(writer, service, &asked, now_ms()).await?;
        return Ok(None);
    }
    let question = asked.question.as_deref().expect("Asked has a question");
    let answer = service.replay(choice, question, running).await;
    match answer {
        Ok(granted) => Ok(Some((asked, granted))),
        Err(causes) => {
            service.release(question).await;
            let mut record = choice.record(ModelChangePhase::Failed, now_ms());
            record.causes = nonempty_causes(causes);
            writer
                .append_with(
                    &mut |_, operations, _| {
                        let record = if stop.requested() || !choice.current(operations) {
                            choice.record(ModelChangePhase::Dropped, now_ms())
                        } else {
                            record.clone()
                        };
                        vec![Record::ModelChange(Box::new(record))]
                    },
                    true,
                )
                .await?;
            Ok(None)
        }
    }
}

fn nonempty_causes(causes: Vec<Value>) -> Vec<Value> {
    if causes.is_empty() {
        return vec![
            serde_json::json!({"module":"broca", "group":"llm-runner", "code":"model_admission_refused", "values":{}}),
        ];
    }
    causes
}

pub(crate) async fn drop_question<W: crate::Writer, P>(
    writer: &mut W,
    service: &dyn Service<P>,
    asked: &ModelChange,
    now_ms: u64,
) -> Result<(), SessionError> {
    service.release_unanswered(asked).await;
    record_dropped(writer, asked, now_ms).await
}

pub(crate) async fn record_dropped<W: crate::Writer>(
    writer: &mut W,
    asked: &ModelChange,
    now_ms: u64,
) -> Result<(), SessionError> {
    let dropped = ModelChange {
        phase: ModelChangePhase::Dropped,
        at_ms: now_ms,
        question: None,
        ..asked.clone()
    };
    writer
        .append(&[Record::ModelChange(Box::new(dropped))], true)
        .await?;
    Ok(())
}

impl Sending {
    pub fn still_current(&self, operations: &Operations) -> bool {
        !self.stop.requested()
            && self.choice.current(operations)
            && operations.run.as_ref().and_then(|run| run.model_change()) == Some(&self.asked)
    }

    pub(crate) fn prepare_record(self, parts: &mut dyn Parts) -> Result<Record, SessionError> {
        let mut settings = self.settings;
        let render = parts
            .put(PartKind::RenderConfig, &self.render)
            .map_err(|_| {
                SessionError::Backend(broca_session_store::backend::BackendError::Corrupt(
                    "could not store the model change's render config",
                ))
            })?;
        if let Some(slot) = settings
            .setup
            .iter_mut()
            .find(|part| part.kind == PartKind::RenderConfig)
        {
            *slot = render;
        } else {
            settings.setup.push(render);
        }
        let mut record = self.choice.record(ModelChangePhase::Sending, self.now_ms);
        record.settings = Some(Box::new(settings));
        Ok(Record::ModelChange(Box::new(record)))
    }
}

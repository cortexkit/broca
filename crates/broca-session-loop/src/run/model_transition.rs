use super::*;
use crate::model_change::{self, Choice, Granted, Sending, Stop};
use broca_session_store::record::{ModelChange, ModelChangePhase, RunSettings};
use std::sync::atomic::{AtomicBool, Ordering};

mod accounts;
pub(super) use accounts::Accounts;

pub(super) fn has_saved_question<W: Writer>(writer: &W, step: u64) -> bool {
    run_state(writer)
        .model_change()
        .is_some_and(|record| record.phase == ModelChangePhase::Asked && record.step_id == step)
}

pub(super) struct Active<P: Provider> {
    granted: Granted<P>,
    asked: ModelChange,
    pub(super) previous: Option<Box<Active<P>>>,
    pub(super) previous_admission: Admission,
    pub(super) previous_budget: Option<Arc<crate::spend_limit::RunBudget>>,
    invoked: AtomicBool,
    sending_seq: u64,
}

impl<P: Provider> Active<P> {
    pub(super) fn accounts<'a, T>(&'a self, old: &'a Seams<'_, P, T>) -> Option<Accounts<'a, P>> {
        Some(Accounts::new(
            old.account_continue?,
            self.granted.budget.as_deref(),
        ))
    }

    pub(super) fn seams<'a, T>(
        &'a self,
        old: &'a Seams<'_, P, T>,
        accounts: Option<&'a Accounts<'a, P>>,
    ) -> Seams<'a, P, T> {
        let mut seams = old.moved_to(
            &self.granted.provider,
            self.granted
                .admission
                .auth_selection
                .clone()
                .expect("a routed model has an account"),
        );
        seams.account_continue = accounts.map(|accounts| accounts as _);
        seams
    }

    pub(super) async fn overtaken<W: Writer, T>(
        &self,
        writer: &mut W,
        seams: &Seams<'_, P, T>,
    ) -> Result<bool, SessionError> {
        if self.invoked() {
            return Ok(false);
        }
        writer.caught_up().await?;
        let operations = writer.operations();
        Ok(self
            .granted
            .valid_until_ms
            .is_some_and(|end| (seams.now_ms)() >= end)
            || seams.cancel.is_cancelled()
            || seams.stop.is_cancelled()
            || seams.is_accepting_drain()
            || operations
                .run
                .as_ref()
                .is_none_or(|run| run.cancel.is_some())
            || operations
                .plan
                .as_ref()
                .is_none_or(|plan| plan.accepted_generation != self.asked.generation))
    }

    pub(super) fn invoked(&self) -> bool {
        self.invoked.load(Ordering::Acquire)
    }

    pub(super) fn reports_attempt_evidence(&self) -> bool {
        self.granted.provider.reports_attempt_evidence()
    }

    pub(super) fn budget(&self) -> Option<Arc<crate::spend_limit::RunBudget>> {
        self.granted.budget.clone()
    }

    pub(super) fn replaces<T>(&mut self, previous: Option<Self>, seams: &Seams<'_, P, T>) {
        self.previous_budget = previous.as_ref().and_then(Self::budget).or_else(|| {
            seams
                .account_continue
                .and_then(|accounts| accounts.model_budget())
        });
        self.previous = previous.map(Box::new);
    }

    pub(super) fn invoking(&self, reports: Option<&dyn AccountReports>) {
        if !self.invoked.swap(true, Ordering::AcqRel) {
            if let (Some(reports), Some(selection)) =
                (reports, self.granted.admission.auth_selection.as_ref())
            {
                reports.model_admitted(self.sending_seq, selection);
            }
        }
    }

    pub(super) async fn drop_before_send<W: Writer, T>(
        &self,
        writer: &mut W,
        seams: &Seams<'_, P, T>,
    ) -> Result<(), LoopError> {
        debug_assert!(!self.invoked());
        let service = seams
            .account_continue
            .and_then(|accounts| accounts.model_changes())
            .expect("a model admission has a release service");
        let dropped = ModelChange {
            phase: ModelChangePhase::Dropped,
            at_ms: (seams.now_ms)(),
            question: None,
            ..self.asked.clone()
        };
        writer
            .append(&[Record::ModelChange(Box::new(dropped))], true)
            .await?;
        if let Some(budget) = &self.granted.budget {
            budget.release_abandoned_hold(&self.asked.run_id);
        }
        service
            .release(
                self.asked
                    .question
                    .as_deref()
                    .expect("Asked has a question"),
            )
            .await;
        Ok(())
    }

    pub(super) async fn drop_if_unsent<W: Writer, T>(
        &self,
        writer: &mut W,
        seams: &Seams<'_, P, T>,
    ) -> Result<(), LoopError> {
        if !self.invoked() {
            self.drop_before_send(writer, seams).await?;
        }
        Ok(())
    }
}

impl<P: Provider> Drop for Active<P> {
    fn drop(&mut self) {
        self.granted.provider.close_run_transport();
    }
}

pub(super) async fn begin<W: Writer, P: Provider, T>(
    writer: &mut W,
    running: &Admission,
    seams: &Seams<'_, P, T>,
    step_id: u64,
    attempt: u32,
) -> Result<Option<Active<P>>, LoopError> {
    let run = run_state(writer);
    let waiting = run
        .model_wait
        .as_ref()
        .is_some_and(|wait| wait.from == broca_session_store::record::ModelMoment::NextStep);
    let outstanding = run
        .model_change()
        .is_some_and(|record| record.phase == ModelChangePhase::Asked);
    if !waiting && !outstanding {
        return Ok(None);
    }
    let Some(service) = seams
        .account_continue
        .and_then(|accounts| accounts.model_changes())
    else {
        return Ok(None);
    };
    let stop = Stop {
        cancel: seams.cancel.clone(),
        stop: seams.stop.clone(),
        drain: seams.accepting_drain.clone(),
    };
    loop {
        let candidate = Choice::at_step(writer.operations(), step_id, attempt);
        let Some(choice) = candidate.as_ref().filter(|_| !stop.requested()) else {
            if let Some(asked) = run_state(writer)
                .model_change()
                .filter(|record| record.phase == ModelChangePhase::Asked)
                .cloned()
            {
                model_change::drop_question(writer, service, &asked, (seams.now_ms)()).await?;
            }
            return Ok(None);
        };
        let active = Box::pin(try_choice(writer, running, seams, service, choice, &stop)).await?;
        if active.is_some()
            || stop.requested()
            || Choice::at_step(writer.operations(), step_id, attempt).as_ref() == Some(choice)
        {
            return Ok(active);
        }
    }
}

async fn try_choice<W: Writer, P: Provider, T>(
    writer: &mut W,
    running: &Admission,
    seams: &Seams<'_, P, T>,
    service: &dyn model_change::Service<P>,
    choice: &Choice,
    stop: &Stop,
) -> Result<Option<Active<P>>, LoopError> {
    let Some((asked, granted)) = model_change::ask(
        writer,
        service,
        choice,
        running,
        stop,
        seams.now_ms,
        seams.compaction_session.clone(),
    )
    .await?
    else {
        return Ok(None);
    };
    let now = (seams.now_ms)();
    let start = run_state(writer)
        .start
        .as_ref()
        .expect("the following run has a start");
    let admission = &granted.admission;
    let Some(selection) = &admission.auth_selection else {
        discard_grant(writer, service, &asked, &granted, now).await?;
        return Ok(None);
    };
    let settings = RunSettings {
        model: admission.model.clone(),
        setup: start.setup.clone(),
        renderer_version: admission.renderer_version,
        render_identity: None,
        context_limit: admission.context_limit,
        service_tier: admission.service_tier.map(|tier| tier.as_str().to_owned()),
        auth_selection: Some(
            crate::spend_limit::FirstStepGrant::selection_value(
                selection,
                granted.budget.as_deref(),
                &admission.render_config,
            )
            .map_err(|error| LoopError::Parts(error.to_string()))?,
        ),
        refusal_schedule: refusal_schedule(writer, admission)?,
        choices: Some(choices(admission)?),
        admission_id: selection
            .account_decision
            .as_ref()
            .and_then(|decision| decision.admission_id.clone()),
        render_key: crate::parts::render_key(&admission.render_config).map_err(LoopError::Parts)?,
    };
    let (render, identity) = broca_provider::render_identity::split(&admission.render_config);
    let sending = Sending {
        choice: choice.clone(),
        asked: asked.clone(),
        settings: RunSettings {
            render_identity: identity,
            ..settings
        },
        render,
        valid_until_ms: granted.valid_until_ms,
        stop: stop.clone(),
        now_ms: now,
    };
    let Some((sending_seq, _)) = writer.commit_model_sending(sending).await? else {
        discard_grant(writer, service, &asked, &granted, (seams.now_ms)()).await?;
        return Ok(None);
    };
    granted.provider.bind_run_transport(&seams.bind);
    writer.set_attempt_evidence(granted.provider.reports_attempt_evidence());
    Ok(Some(Active {
        granted,
        asked,
        previous: None,
        previous_budget: None,
        previous_admission: running.clone(),
        invoked: AtomicBool::new(false),
        sending_seq,
    }))
}

async fn discard_grant<W: Writer, P>(
    writer: &mut W,
    service: &dyn model_change::Service<P>,
    asked: &ModelChange,
    granted: &model_change::Granted<P>,
    now_ms: u64,
) -> Result<(), LoopError> {
    if let Some(budget) = &granted.budget {
        budget.release_abandoned_hold(&asked.run_id);
    }
    service
        .release(asked.question.as_deref().expect("Asked has a question"))
        .await;
    model_change::record_dropped(writer, asked, now_ms).await?;
    Ok(())
}

fn choices(admission: &Admission) -> Result<Value, LoopError> {
    let mut config = serde_json::Map::new();
    config.insert("generation".into(), json!(admission.generation));
    for (name, value) in [
        (
            "asked_context_limit",
            admission.asked_context_limit.map(|limit| json!(limit)),
        ),
        (
            "provider_options",
            (!admission.provider_options.is_null()).then(|| admission.provider_options.clone()),
        ),
        ("account_route", to_value(admission.account_route.as_ref())?),
        (
            "account_limit_pause",
            admission.account_limit_pause.then_some(json!(true)),
        ),
        ("route_limits", to_value(admission.route_limits.as_ref())?),
        (
            "served_provider",
            to_value(admission.served_provider.as_ref())?,
        ),
        ("trust_id", to_value(admission.trust_id.as_ref())?),
        ("variant", to_value(admission.variant.as_ref())?),
        (
            "context_management",
            to_value(admission.context_management.as_ref())?,
        ),
    ] {
        if let Some(value) = value {
            config.insert(name.into(), value);
        }
    }
    let mut choices = json!({"config":config});
    if !admission.transport.is_empty() {
        choices["transport"] = json!(admission.transport);
    }
    Ok(choices)
}

pub(super) struct PreparedStep {
    pub(super) admission: Admission,
    pub(super) plan: Option<crate::writer::RidingRefresh>,
    pub(super) manifest: ToolManifest,
    pub(super) episodes: Arc<RenderHistory>,
    pub(super) removals: Option<crate::responses_reasoning::ResponsesReasoningRemovals>,
}

pub(super) async fn prepare_step<W: Writer>(
    writer: &mut W,
    parts: &dyn Parts,
    previous: &Admission,
    step: u64,
    tool_sets: &mut ToolSetCache,
) -> Result<PreparedStep, LoopError> {
    let mut admission = frozen_admission(run_state(writer), parts)?;
    admission.head_turn = previous.head_turn;
    previous.mid_run.replay.overlay(&mut admission, step);
    let plan = if let Some((refresh, staged)) =
        mid_run::stage_model_plan(writer, parts, &admission, step).await?
    {
        admission = staged;
        Some(refresh)
    } else {
        None
    };
    let manifest = plan_notes::dispatch_manifest(writer, &admission)?;
    let episodes = Arc::new(
        render_history(
            writer,
            parts,
            tool_sets,
            admission.mid_run.signed_floor.as_ref(),
        )
        .await?,
    );
    let removals = reasoning(writer, &admission).await?;
    Ok(PreparedStep {
        admission,
        plan,
        manifest,
        episodes,
        removals,
    })
}

/// Keep the question pending until the loop can append the approved credential and
/// Resumed together. A separate AuthRefrozen would hide the attempt-free pause.
pub(super) fn return_admitted(
    run: &broca_session_store::fold::operations::Run,
    auth: Option<&broca_records::record::AuthSelection>,
) -> bool {
    run.pending_model_readmission().is_some()
        && run
            .model_placement()
            .and_then(|placement| placement.admission_id())
            .is_some_and(|id| {
                auth.and_then(|auth| auth.account_decision.as_ref())
                    .and_then(|decision| decision.admission_id.as_deref())
                    == Some(id)
            })
}

pub(super) async fn reasoning<W: Writer>(
    writer: &W,
    admission: &Admission,
) -> Result<Option<crate::responses_reasoning::ResponsesReasoningRemovals>, LoopError> {
    if !crate::responses_reasoning::ResponsesReasoningRemovals::applies(&admission.render_config) {
        return Ok(None);
    }
    Ok(Some(
        writer
            .responses_reasoning_removals(
                &admission.run_id,
                writer.conversation().window_start(),
                None,
            )
            .await?,
    ))
}

/// A superseded plan still governed the request and its tool batch. It never
/// became the durable plan for the next step.
pub(super) async fn reload_current_plan<W: Writer>(
    writer: &W,
    parts: &dyn Parts,
    tried: &Admission,
) -> Result<Admission, LoopError> {
    let run = run_state(writer);
    let mut next = frozen_admission(run, parts)?;
    let step = run.completed_steps + 1;
    mid_run::read(writer, parts, &run.run_id, step)
        .await?
        .overlay(&mut next, step);
    next.head_turn = tried.head_turn;
    Ok(next)
}

pub(super) async fn complete<W: Writer>(
    writer: &mut W,
    run_id: &str,
    step: u64,
    now: u64,
    staged: Option<crate::writer::RidingRefresh>,
) -> Result<Option<u64>, LoopError> {
    let Some(sending) = run_state(writer).model_change().filter(|change| {
        change.phase == ModelChangePhase::Sending
            && change.run_id == run_id
            && change.step_id == step
    }) else {
        return Ok(None);
    };
    let done = broca_session_store::record::ModelChange {
        at_ms: now,
        phase: ModelChangePhase::Done,
        settings: None,
        ..sending.clone()
    };
    let seq = if let Some(staged) = staged {
        let mut seq = None;
        writer
            .append_with(
                &mut |_, operations, first| {
                    let current = operations
                        .plan
                        .as_ref()
                        .and_then(|plan| plan.pending.as_ref())
                        .is_some_and(|pending| pending.generation == staged.applied.generation);
                    let mut records = Vec::new();
                    if current {
                        records.push(Record::RefreshApplied(staged.applied.clone()));
                    }
                    seq = Some(first + records.len() as u64);
                    records.push(Record::ModelChange(Box::new(done.clone())));
                    records
                },
                true,
            )
            .await?;
        seq
    } else {
        Some(
            writer
                .append(&[Record::ModelChange(Box::new(done))], true)
                .await?,
        )
    };
    Ok(seq)
}

pub(super) async fn recover_sending<W: Writer, P, T>(
    writer: &mut W,
    parts: &dyn Parts,
    admission: &Admission,
    seams: &Seams<'_, P, T>,
) -> Result<(), LoopError> {
    let Some(sending) = run_state(writer)
        .model_change()
        .filter(|change| change.phase == ModelChangePhase::Sending)
    else {
        return Ok(());
    };
    let step = sending.step_id;
    let replaced = run_state(writer).model_trial_from().and_then(|prior| {
        let auth = prior.auth?;
        let id = prior
            .placement
            .and_then(|placement| placement.admission_id())
            .or_else(|| auth.pointer("/account_decision/admission_id")?.as_str())?;
        Some((auth.clone(), id.to_owned()))
    });
    let used = run_state(writer).completed_steps > 0;
    // Nothing durable proves the process stopped before dispatch. Commit to the
    // trial model before recovering its step: it may already have the request.
    let staged = mid_run::stage_model_plan(writer, parts, admission, step)
        .await?
        .map(|(refresh, _)| refresh);
    if let Some(seq) = complete(writer, &admission.run_id, step, (seams.now_ms)(), staged).await? {
        if let Some(((auth, id), service)) = replaced.zip(
            seams
                .account_continue
                .and_then(|accounts| accounts.model_changes()),
        ) {
            service
                .release_recovered(model_change::Retirement {
                    run_id: &admission.run_id,
                    admission_id: &id,
                    auth: &auth,
                    used,
                    event_id: &super::event_id(writer, seq),
                })
                .await;
        }
    }
    Ok(())
}

mod outcome;
pub(super) use outcome::{finish_trial, RefusalEvidence};

pub(super) fn is_answer_frame(event: Option<&NormalizedEvent>) -> bool {
    match event {
        Some(NormalizedEvent::Display(display)) => {
            matches!(display, broca_protocol::DisplayEvent::BlockStarted { .. })
                || optional::displayed_output(display)
        }
        Some(NormalizedEvent::Control(
            ProviderControl::AssistantMessage { .. }
            | ProviderControl::ToolArgsTrailingGarbage { .. },
        )) => true,
        _ => false,
    }
}

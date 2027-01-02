use super::{Operations, Run, SetupInForce};
use crate::record::{ModelChange, ModelChangePhase, Record, ReplacedSettings, RunStart};
use broca_records::settings_timeline::SettingsTimeline;
use serde_json::Value;

crate::message! {
    /// The last transition and the settings it may still return to.
    #[derive(Debug, Clone, PartialEq)]
    pub(crate) struct ModelTransition {
        1 req record: Box<ModelChange>,
        2 opt replaced: Box<ReplacedSettings>,
        3 opt previous_placement: Placement,
        /// A model may have answered before its explicit outcome reached disk.
        4 opt settled: bool,
    }
}

crate::message! {
    /// A change can explicitly clear the routing admission. Absence of the
    /// whole placement, in contrast, means to use the ordinary run-start rules.
    #[derive(Debug, Clone, PartialEq)]
    pub struct Placement {
        1 opt admission_id: String,
    }
}

impl Placement {
    pub fn admission_id(&self) -> Option<&str> {
        self.admission_id.as_deref()
    }
}

impl Run {
    /// The latest transition, if the run has not ended.
    pub fn model_change(&self) -> Option<&ModelChange> {
        self.model_transition
            .as_ref()
            .map(|state| state.record.as_ref())
    }

    /// The placement to use instead of the original routing admission.
    pub fn model_placement(&self) -> Option<&Placement> {
        self.model_placement.as_ref()
    }

    /// Settings still entitled to the turn while an outgoing request is a trial.
    /// These go away when the model answers or the writer settles the trial.
    pub fn model_trial_from(&self) -> Option<ModelTrialFrom<'_>> {
        let state = self.model_transition.as_ref()?;
        let replaced = state.replaced.as_ref()?;
        Some(ModelTrialFrom {
            model: &replaced.model,
            service_tier: replaced.service_tier.as_deref(),
            variant: replaced
                .choices
                .as_ref()
                .and_then(|choices| choices.pointer("/config/variant"))
                .and_then(Value::as_str),
            auth: replaced
                .refrozen_auth
                .as_ref()
                .or(replaced.auth_selection.as_ref()),
            placement: state.previous_placement.as_ref(),
        })
    }

    /// A return to the old model may need a fresh admission. Its first
    /// matching auth refreeze is the durable answer to that question.
    pub fn pending_model_readmission(&self) -> Option<&ModelChange> {
        let change = self.model_change().filter(|change| {
            change.phase == ModelChangePhase::Failed && change.question.is_some()
        })?;
        let placed = self.model_placement()?.admission_id();
        let frozen = self
            .refrozen_auth
            .as_ref()
            .or_else(|| self.start.as_ref()?.auth_selection.as_ref());
        let admitted = frozen
            .and_then(|auth| auth.pointer("/account_decision/admission_id"))
            .and_then(Value::as_str);
        (placed != admitted || placed.is_none()).then_some(change)
    }

    pub(crate) fn replaced_setup(&self) -> &[crate::record::PartRef] {
        self.model_transition
            .as_ref()
            .and_then(|state| state.replaced.as_ref())
            .map_or(&[], |replaced| &replaced.setup)
    }

    pub(in crate::fold) fn model_answered(&mut self, run_id: &str, step_id: u64) {
        if let Some(state) = self.model_transition.as_mut().filter(|state| {
            state.record.run_id == run_id
                && state.record.step_id == step_id
                && state.record.phase == ModelChangePhase::Sending
        }) {
            state.replaced = None;
            state.previous_placement = None;
            state.settled = Some(true);
        }
    }

    /// Apply the model and refreeze records in order. This same projection
    /// supplies settings at earlier positions to readers walking the ledger.
    pub(in crate::fold) fn set_model_settings(&mut self, record: &Record) -> bool {
        match record {
            Record::ConfigRefrozen(refrozen) if refrozen.run_id == self.run_id => {
                let context_limit = refrozen
                    .context_limit
                    .or_else(|| self.refrozen_context_limit());
                self.refrozen_render = Some(serde_json::json!({
                    "renderer_version": refrozen.renderer_version,
                    "render_config": refrozen.render_config,
                }));
                if let (Some(window), Some(render)) = (context_limit, &mut self.refrozen_render) {
                    render["context_limit"] = window.into();
                }
                true
            }
            Record::AuthRefrozen(refrozen) if refrozen.run_id == self.run_id => {
                self.refrozen_auth = Some(refrozen.auth_selection.clone());
                true
            }
            Record::ModelChange(change)
                if change.run_id == self.run_id && self.finished.is_none() =>
            {
                self.apply_model_change(change)
            }
            _ => false,
        }
    }

    fn apply_model_change(&mut self, change: &ModelChange) -> bool {
        use ModelChangePhase::*;

        let Some(start) = self.start.as_mut() else {
            return false;
        };
        let previous = self.model_transition.take();
        let mut state = ModelTransition {
            record: Box::new(change.clone()),
            replaced: None,
            previous_placement: None,
            settled: None,
        };
        let mut changed = false;
        match change.phase {
            Sending => {
                if let Some(settings) = &change.settings {
                    state.replaced = Some(Box::new(ReplacedSettings::capture(
                        start,
                        self.refrozen_render.take(),
                        self.refrozen_auth.take(),
                    )));
                    state.previous_placement = self.model_placement.take();
                    self.model_placement = Some(Placement {
                        admission_id: settings.admission_id.clone(),
                    });
                    settings.install(start);
                    changed = true;
                }
            }
            // Dropped after Sending: the choice was overtaken or the turn stopped before a request
            // left, so the old settings come back and their admission still holds.
            Failed | Dropped => {
                if let Some(previous) =
                    previous.filter(|state| state.record.generation == change.generation)
                {
                    if let Some(replaced) = previous.replaced {
                        (self.refrozen_render, self.refrozen_auth) = replaced.restore(start);
                        self.model_placement = previous.previous_placement;
                        changed = true;
                    }
                }
                if let Ok(Some(question)) = change.validated_question(true) {
                    self.model_placement = Some(Placement {
                        admission_id: Some(question.admission.params.admission_id),
                    });
                    changed = true;
                }
            }
            Asked | Done => {}
        }
        self.model_transition = Some(Box::new(state));
        changed
    }

    pub(in crate::fold) fn clear_model_change(&mut self) {
        self.model_transition = None;
    }
}

pub struct ModelTrialFrom<'a> {
    pub model: &'a broca_protocol::request::ModelHandle,
    pub service_tier: Option<&'a str>,
    pub variant: Option<&'a str>,
    pub auth: Option<&'a Value>,
    pub placement: Option<&'a Placement>,
}

impl Operations {
    /// Validate new transitions before fencing or changing the session. Replaying a
    /// stored transition must not depend on the rules of the present writer.
    pub(crate) fn check_model_changes(&self, records: &[Record]) -> Result<bool, &'static str> {
        use ModelChangePhase::*;

        if !records
            .iter()
            .any(|record| matches!(record, Record::ModelChange(_)))
        {
            return Ok(false);
        }
        let mut run = self.run.clone();
        for record in records {
            match record {
                Record::RunStart(start) => run = Some(Run::new(start)),
                Record::RunEnd(_) => run = None,
                Record::Assistant(answer) => {
                    if let Some(run) = &mut run {
                        run.model_answered(&answer.run_id, answer.step_id);
                    }
                }
                Record::StepEnd(step) => {
                    if let Some(run) = &mut run {
                        run.model_answered(&step.run_id, step.step_id);
                    }
                }
                Record::ModelChange(change) => {
                    change
                        .validate()
                        .map_err(|_| "invalid model change fields")?;
                    let active = run
                        .as_mut()
                        .filter(|run| run.run_id == change.run_id && run.finished.is_none())
                        .ok_or("model change does not name the active run")?;
                    let previous = active.model_transition.as_ref();
                    let same = previous.is_some_and(|p| {
                        p.record.generation == change.generation
                            && p.record.step_id == change.step_id
                            && p.record.attempt == change.attempt
                    });
                    let ordered = match (previous.map(|p| p.record.phase), change.phase) {
                        (None, Asked) => true,
                        (Some(Done | Failed | Dropped), Asked) => {
                            previous.is_some_and(|p| p.record.generation < change.generation)
                        }
                        (Some(Sending), Asked) => previous.is_some_and(|p| {
                            p.settled == Some(true) && p.record.generation < change.generation
                        }),
                        (Some(Asked), Sending | Dropped) => same,
                        (Some(Asked), Failed) => same && change.question.is_none(),
                        (Some(Sending), Done) => same,
                        (Some(Sending), Failed | Dropped) => {
                            same && previous.is_none_or(|p| p.settled != Some(true))
                        }
                        _ => false,
                    };
                    if !ordered {
                        return Err("model change phases are out of order");
                    }
                    if change.phase == Asked
                        && !active
                            .start
                            .as_ref()
                            .is_some_and(|start| start.model_follow.is_some())
                    {
                        return Err("the run did not leave its model to the session");
                    }
                    if change.question.is_some() && change.validated_question(true).is_err() {
                        return Err("invalid saved question for model change");
                    }
                    if change.phase == Sending {
                        if let Some(admission) = change
                            .settings
                            .as_ref()
                            .and_then(|settings| settings.admission_id.as_deref())
                        {
                            let question = previous.and_then(|state| {
                                state.record.validated_question(true).ok().flatten()
                            });
                            if !question.is_some_and(|question| {
                                question.admission.params.admission_id == admission
                            }) {
                                return Err("the new settings name a different admission than the saved question");
                            }
                        }
                    }
                    active.set_model_settings(record);
                }
                _ => {}
            }
        }
        Ok(true)
    }

    pub(in crate::fold) fn apply_model_settings(&mut self, record: &Record) {
        let Some(run) = &mut self.run else {
            return;
        };
        if !run.set_model_settings(record) || !matches!(record, Record::ModelChange(_)) {
            return;
        }
        if let Some(start) = &run.start {
            self.estimate.get_or_insert_with(Default::default).run_model =
                Some(start.model.clone());
            let mut parts = start.setup.clone();
            parts.sort();
            self.setup = Some(SetupInForce {
                parts,
                model: Some(start.model.clone()),
            });
            self.refusal_schedule.clone_from(&start.refusal_schedule);
            self.refusal_round_started_at_ms = None;
            self.pending_refusal_time = None;
            run.refused_step = None;
        }
    }

    /// Transcript records do not otherwise pass through the operational fold.
    pub fn observe_model_answer(&mut self, record: &Record) {
        if let (Some(run), Record::Assistant(answer)) = (&mut self.run, record) {
            run.model_answered(&answer.run_id, answer.step_id);
        }
    }
}

/// Effective settings at one ledger position. The render and auth refreezes
/// overlay this start only, never the settings of a different model.
#[derive(Debug, Clone)]
pub struct SettingsAt {
    pub start: RunStart,
    pub refrozen_render: Option<Value>,
    pub refrozen_auth: Option<Value>,
    pub model_placement: Option<Placement>,
}

/// A run's model and account settings in record order, for readers that need
/// the settings that were in force when an earlier record was written.
#[derive(Clone)]
pub struct RecordedSettings {
    run: Run,
    timeline: SettingsTimeline<SettingsAt>,
}

impl RecordedSettings {
    pub fn new(seq: u64, start: &RunStart) -> Self {
        Self::from_run(seq, &Run::new(start)).expect("the start is present")
    }

    /// Begin from a checkpoint when earlier records have already been folded.
    pub fn from_run(seq: u64, run: &Run) -> Option<Self> {
        let mut state = Run::new(run.start.as_ref()?);
        state.refrozen_render.clone_from(&run.refrozen_render);
        state.refrozen_auth.clone_from(&run.refrozen_auth);
        state.model_transition.clone_from(&run.model_transition);
        state.model_placement.clone_from(&run.model_placement);
        state.finished = run.finished;
        let mut settings = Self {
            run: state,
            timeline: SettingsTimeline::default(),
        };
        settings.save(seq);
        Some(settings)
    }

    fn save(&mut self, seq: u64) {
        if let Some(start) = &self.run.start {
            self.timeline.push(
                seq,
                SettingsAt {
                    start: start.clone(),
                    refrozen_render: self.run.refrozen_render.clone(),
                    refrozen_auth: self.run.refrozen_auth.clone(),
                    model_placement: self.run.model_placement.clone(),
                },
            );
        }
    }

    pub fn observe(&mut self, seq: u64, record: &Record) -> bool {
        match record {
            Record::Assistant(answer) => self.run.model_answered(&answer.run_id, answer.step_id),
            Record::StepEnd(step) => self.run.model_answered(&step.run_id, step.step_id),
            Record::RunEnd(end) if end.run_id == self.run.run_id => {
                self.run.finished = Some(end.reason);
                self.run.clear_model_change();
            }
            _ => {}
        }
        let changed = self.run.set_model_settings(record);
        if changed {
            self.save(seq);
        }
        changed
    }

    pub fn at(&self, seq: u64) -> Option<&SettingsAt> {
        self.timeline.at(seq)
    }
}

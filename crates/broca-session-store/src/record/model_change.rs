//! The durable boundary between two models answering the same run.

use broca_protocol::request::ModelHandle;
use serde::Serialize;
use serde_json::Value;

use super::{AccountQuestion, InvalidAccountQuestion, PartRef, RunStart, ValidatedAccountQuestion};
use crate::codec::{DecodeError, DecodeErrorKind, Digest};

crate::values! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
    pub enum ModelChangePhase {
        1 Asked,
        2 Sending,
        3 Done,
        4 Failed,
        5 Dropped,
    }
}

crate::message! {
    @closed
    /// A reader must know every part of the transition before resuming the run. Skipping
    /// a field could lose a change to the model, its request bytes, or who pays for it.
    #[derive(Debug, Clone, PartialEq, Serialize)]
    pub struct ModelChange {
        1 req run_id: String,
        2 req generation: u64,
        3 req phase: ModelChangePhase,
        4 req step_id: u64,
        5 req attempt: u32,
        6 req at_ms: u64,
        #[serde(skip_serializing)]
        7 opt question: Box<AccountQuestion>,
        #[serde(skip_serializing)]
        8 opt settings: Box<RunSettings>,
        9 rep causes: Value,
    } => ModelChange::validate
}

impl ModelChange {
    /// The saved question may only be used for this run, and never files an approval card.
    pub fn validated_question(
        &self,
        wire_mode_present: bool,
    ) -> Result<Option<ValidatedAccountQuestion>, InvalidAccountQuestion> {
        let Some(question) = &self.question else {
            return Ok(None);
        };
        let saved = question.validated(&format!("sub-{}", self.run_id), wire_mode_present)?;
        let params = &saved.admission.params;
        if params.run_id.as_deref() != Some(self.run_id.as_str())
            || params.admission_id == self.run_id
            || !params.card_never()
        {
            return Err(InvalidAccountQuestion);
        }
        Ok(Some(saved))
    }

    pub(crate) fn validate(&self) -> Result<(), DecodeError> {
        use ModelChangePhase::*;

        let bad = |why| DecodeError::new("ModelChange", DecodeErrorKind::BadValue(why));
        if self.run_id.trim().is_empty() || self.run_id.chars().any(char::is_control) {
            return Err(bad("invalid run identifier"));
        }
        if self.step_id == 0 {
            return Err(bad("expected a positive step number"));
        }
        match (
            self.phase,
            self.question.is_some(),
            self.settings.is_some(),
            self.causes.is_empty(),
        ) {
            (Asked, true, false, true)
            | (Sending, false, true, true)
            | (Done | Dropped, false, false, true)
            | (Failed, _, false, false) => {}
            _ => return Err(bad("invalid fields for model change phase")),
        }
        if let Some(settings) = &self.settings {
            settings.validate()?;
            if settings.admission_id.as_deref().is_some_and(|id| {
                id == self.run_id || !broca_records::admission_id::is_of_run(id, &self.run_id)
            }) {
                return Err(bad("the new admission does not name this run"));
            }
        }
        Ok(())
    }
}

crate::message! {
    @closed
    /// The complete model-owned portion of a run after the change, not a second run start.
    /// A reader cannot safely install only the settings it recognizes.
    #[derive(Debug, Clone, PartialEq, Serialize)]
    pub struct RunSettings {
        1 req model: ModelHandle,
        /// All setup references, in run start order.
        2 rep setup: PartRef,
        3 req renderer_version: u32,
        4 opt render_identity: Value,
        5 opt context_limit: u64,
        6 opt service_tier: String,
        7 opt auth_selection: Value,
        8 opt refusal_schedule: Value,
        9 opt choices: Value,
        10 opt admission_id: String,
        11 req render_key: Digest,
    } => RunSettings::validate
}

const CONFIG_KEYS: &[&str] = &[
    "account_limit_pause",
    "account_route",
    "asked_context_limit",
    "cache_tiers",
    "context_management",
    "generation",
    "provider_options",
    "route_limits",
    "served_provider",
    "trust_id",
    "variant",
];

impl RunSettings {
    fn validate(&self) -> Result<(), DecodeError> {
        if self.choices.as_ref().is_some_and(|choices| {
            choices.as_object().is_none_or(|members| {
                members.iter().any(|(key, value)| match key.as_str() {
                    "config" => value.as_object().is_none_or(|config| {
                        config
                            .keys()
                            .any(|key| !CONFIG_KEYS.contains(&key.as_str()))
                    }),
                    "transport" => false,
                    _ => true,
                })
            })
        }) {
            return Err(DecodeError::new(
                "RunSettings.choices",
                DecodeErrorKind::BadValue("expected only model-owned run choices"),
            ));
        }
        Ok(())
    }

    /// Install only the model's choices; an absent choice clears an old value.
    pub(crate) fn install(&self, start: &mut RunStart) {
        start.model = self.model.clone();
        start.setup.clone_from(&self.setup);
        start.renderer_version = self.renderer_version;
        start.render_identity.clone_from(&self.render_identity);
        start.context_limit = self.context_limit;
        start.service_tier.clone_from(&self.service_tier);
        start.auth_selection.clone_from(&self.auth_selection);
        start.refusal_schedule.clone_from(&self.refusal_schedule);
        install_choices(start, self.choices.as_ref());
    }
}

fn install_choices(start: &mut RunStart, new: Option<&Value>) {
    let mut choices = start
        .run_choices
        .take()
        .and_then(into_object)
        .unwrap_or_default();
    let mut config = choices
        .remove("config")
        .and_then(into_object)
        .unwrap_or_default();
    for key in CONFIG_KEYS {
        config.remove(*key);
    }
    if let Some(new) = new.and_then(|v| v.get("config")).and_then(Value::as_object) {
        config.extend(new.clone());
    }
    if !config.is_empty() {
        choices.insert("config".into(), Value::Object(config));
    }
    choices.remove("transport");
    if let Some(transport) = new.and_then(|v| v.get("transport")) {
        choices.insert("transport".into(), transport.clone());
    }
    start.run_choices = (!choices.is_empty()).then_some(Value::Object(choices));
}

crate::message! {
    /// A fold snapshot needs the old settings but not the episode's render key. The
    /// conversation keeps that key with the old episode, even across a checkpoint.
    #[derive(Debug, Clone, PartialEq)]
    pub(crate) struct ReplacedSettings {
        1 req model: ModelHandle,
        2 rep setup: PartRef,
        3 req renderer_version: u32,
        4 opt render_identity: Value,
        5 opt context_limit: u64,
        6 opt service_tier: String,
        7 opt auth_selection: Value,
        8 opt refusal_schedule: Value,
        9 opt choices: Value,
        10 opt refrozen_render: Value,
        11 opt refrozen_auth: Value,
    }
}

impl ReplacedSettings {
    pub(crate) fn capture(
        start: &RunStart,
        refrozen_render: Option<Value>,
        refrozen_auth: Option<Value>,
    ) -> Self {
        let mut choices = serde_json::Map::new();
        if let Some(old) = &start.run_choices {
            if let Some(config) = old.get("config").and_then(Value::as_object) {
                choices.insert(
                    "config".into(),
                    Value::Object(
                        config
                            .iter()
                            .filter(|(key, _)| CONFIG_KEYS.contains(&key.as_str()))
                            .map(|(key, value)| (key.clone(), value.clone()))
                            .collect(),
                    ),
                );
            }
            if let Some(transport) = old.get("transport") {
                choices.insert("transport".into(), transport.clone());
            }
        }
        Self {
            model: start.model.clone(),
            setup: start.setup.clone(),
            renderer_version: start.renderer_version,
            render_identity: start.render_identity.clone(),
            context_limit: start.context_limit,
            service_tier: start.service_tier.clone(),
            auth_selection: start.auth_selection.clone(),
            refusal_schedule: start.refusal_schedule.clone(),
            choices: (!choices.is_empty()).then_some(Value::Object(choices)),
            refrozen_render,
            refrozen_auth,
        }
    }

    pub(crate) fn restore(self, start: &mut RunStart) -> (Option<Value>, Option<Value>) {
        start.model = self.model;
        start.setup = self.setup;
        start.renderer_version = self.renderer_version;
        start.render_identity = self.render_identity;
        start.context_limit = self.context_limit;
        start.service_tier = self.service_tier;
        start.auth_selection = self.auth_selection;
        start.refusal_schedule = self.refusal_schedule;
        install_choices(start, self.choices.as_ref());
        (self.refrozen_render, self.refrozen_auth)
    }
}

fn into_object(value: Value) -> Option<serde_json::Map<String, Value>> {
    match value {
        Value::Object(members) => Some(members),
        _ => None,
    }
}

//! The `model_retired` account observation: a provider's structured statement, on one attempt
//! of a run routing admitted, that the model routing admitted the run for is retired.
//!
//! The transport recognises the statement (see `AttemptAccountObservation::model_retired`); this
//! module decides whether it is about the model routing admitted, and builds the report. The
//! report names the provider and model exactly as the run's `route.account_for` named them, so
//! a fallback model, an alias or a wire id never reaches routing.

use broca_protocol::request::{AccountRoute, ModelHandle};
use broca_protocol::ModelAttempt;
use serde_json::{json, Value};

use super::{report, AccountChoice};

/// The observation kind.
pub const MODEL_RETIRED: &str = "model_retired";

/// The model a routing admission was asked for, and the provider and model names
/// `route.account_for` gave routing for it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AdmittedTarget {
    model: ModelHandle,
    provider: String,
    routed_model: String,
}

impl AdmittedTarget {
    /// The target of an admission asked for `model`, with the names
    /// [`super::account_for_params`] sends for it: the account route's when there is one, else
    /// the model's own provider and model id.
    pub fn new(model: &ModelHandle, account_route: Option<&AccountRoute>) -> Self {
        let (provider, routed_model) =
            super::admitted_names(account_route, &model.provider_module_id, &model.model_id);
        Self {
            model: model.clone(),
            provider: provider.to_owned(),
            routed_model: routed_model.to_owned(),
        }
    }
}

/// The admission target of an episode's reports, or `None` when this episode's admission was
/// not asked for its request's model here, or that model's provider has no recognised
/// retirement statement (see [`broca_provider::recognises_model_retirement`]), so no attempt of
/// the run can produce a report. A fresh run's admission, or a resume's renewed one,
/// was asked now for `model` under `account_route`. A resume that kept its admission (no new
/// choice) was asked for the model and account route its run froze, `frozen`. Any other choice
/// (a static pick, or a previous run's account reused when routing did not answer) holds no
/// admission asked for this request.
pub fn admitted_target(
    choice: &AccountChoice,
    fresh_episode: bool,
    model: &ModelHandle,
    account_route: Option<&AccountRoute>,
    frozen: Option<(&ModelHandle, Option<&AccountRoute>)>,
) -> Option<AdmittedTarget> {
    let (model, account_route) = match (choice, frozen) {
        (AccountChoice::Routed { .. }, _) => (model, account_route),
        (AccountChoice::NotApplicable, Some(frozen)) if !fresh_episode => frozen,
        _ => return None,
    };
    broca_provider::recognises_model_retirement(&model.provider_module_id)
        .then(|| AdmittedTarget::new(model, account_route))
}

/// The `model_retired` report for `attempt`, recorded under `event_id`, when its provider said
/// the model it was sent to is retired and that model is exactly the one admission `target`
/// was asked for. `None` for every other attempt, including one sent to a fallback model.
pub fn model_retired_body(
    event_id: &str,
    admission_id: &str,
    target: &AdmittedTarget,
    attempt: &ModelAttempt,
) -> Option<Value> {
    let retired = attempt
        .account_observation
        .model_retired
        .as_ref()
        .filter(|retired| retired.target == target.model)?;
    let mut body = report(
        MODEL_RETIRED,
        &format!("{event_id}:{MODEL_RETIRED}"),
        admission_id,
    );
    body.insert("provider".into(), json!(target.provider));
    body.insert("model".into(), json!(target.routed_model));
    body.insert("provider_code".into(), json!(retired.provider_code));
    body.insert("status".into(), json!(retired.status));
    body.insert("observed_at_ms".into(), json!(retired.observed_at_ms));
    if let Some(replacement) = &retired.replacement {
        body.insert("replacement".into(), json!(replacement));
    }
    Some(Value::Object(body))
}

/// The `model_retired` report for one provider attempt of a routed fork call admitted as
/// `admission_id` for `model` under `account_route` (the fork's own admission, never its head
/// run's). Its event id is the admission id and the attempt's ordinal within the fork's one
/// step, so each attempt of each fork call has its own. `None` unless the provider said the
/// model the fork's admission was asked for is retired.
pub fn fork_model_retired_body(
    admission_id: &str,
    model: &ModelHandle,
    account_route: Option<&AccountRoute>,
    attempt: &ModelAttempt,
) -> Option<Value> {
    model_retired_body(
        &format!("{admission_id}:{}", attempt.attempt),
        admission_id,
        &AdmittedTarget::new(model, account_route),
        attempt,
    )
}

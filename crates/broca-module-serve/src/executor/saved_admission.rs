//! A spending recheck's saved admission: the request routing refused at a spending limit, kept
//! on the run's pause so the same request can be asked again once the person approves.
//!
//! Only the run's latest pause decides. A pause with saved evidence is replayed exactly; one
//! without keeps the reconstruction older pauses always used, unless the run names a queued
//! placement. Any failure leaves the run waiting on that same pause, where it can still be
//! cancelled, without falling back to a static, reused or earlier credential.

use super::{
    decode_recorded_render_config, AccountChoice, AdmissionList, AuthMode, AuthResolution,
    LiveLoopExecutor, PriorRunView, RunError,
};
use broca_module_serve::account_routing::{
    replay_saved_admission, same_scope, take_saved_admission_decline,
};
use broca_module_serve::serves::GatewayListing;
use broca_protocol::SessionScope;
use broca_provider::service_tier::levels::TierRoute;
use broca_provider::wire::FrozenRenderConfig;
use broca_session_loop::writer::Writer;
use broca_session_store::fold::operations::Run;
use broca_session_store::record::{Pause, Record, SpendLimitQuestion, ValidatedRoutingAdmission};
use broca_session_store::session::SessionError;
use serde_json::Value;
use std::borrow::Cow;
use std::sync::Arc;

/// A recheck's saved admission, read from the run's latest pause.
pub(super) enum Saved {
    Ready(Box<SavedRecheck>),
    /// Saved evidence that cannot drive a request. Routing is not asked at all.
    Unusable,
}

pub(super) struct SavedRecheck {
    admission: ValidatedRoutingAdmission,
    model_return: bool,
    /// The scope the run started under, or `Err` when its start's scope can't be read.
    started_scope: Result<Option<SessionScope>, ()>,
    /// The run already called a provider at the service level it froze.
    provider_call_started: bool,
    pause_seq: Option<u64>,
}

impl Saved {
    pub(super) fn model_return_id(&self) -> Option<&str> {
        match self {
            Self::Ready(saved) if saved.model_return => Some(&saved.admission.params.admission_id),
            _ => None,
        }
    }
}

/// What a spending recheck may ask routing, from the latest pause alone. For a queued placement,
/// search sealed history too: sealing can move the pause out of the open log. Without a readable
/// pause there is no evidence for the saved request, and the run must not reconstruct it.
pub(super) async fn spend_recheck(
    writer: &impl Writer,
    run_id: &str,
    prior: Option<&PriorRunView>,
) -> Result<(bool, Option<Saved>), SessionError> {
    let run = writer
        .operations()
        .run
        .as_ref()
        .filter(|run| run.run_id == run_id);
    match run
        .and_then(|run| run.start.as_ref())
        .map(|start| start.queued_placement_id())
    {
        Some(Ok(Some(_))) => {
            return Ok(match writer.newest_pause(run_id).await {
                Ok(Some((seq, pause))) => from_pause(seq, &pause, run, prior),
                Ok(None) | Err(_) => unusable(),
            });
        }
        Some(Err(_)) => return Ok(unusable()),
        _ => {}
    }
    let records = writer.open_log_records().await?;
    Ok(records
        .iter()
        .rev()
        .find_map(|(seq, record)| match record {
            Record::Pause(pause) if pause.run_id == run_id => Some((*seq, pause)),
            _ => None,
        })
        .map_or((false, None), |(seq, pause)| {
            from_pause(seq, pause, run, prior)
        }))
}

fn unusable() -> (bool, Option<Saved>) {
    (true, Some(Saved::Unusable))
}

/// A failed first send may have retired the old admission with it. Replay the
/// exact saved return question, never a reconstructed continuation of that id.
pub(super) fn model_readmission(run: &Run, prior: Option<&PriorRunView>) -> Option<Saved> {
    let change = run.pending_model_readmission()?;
    let read = || {
        let start = run.start.as_ref()?;
        let config = &prior?.config;
        let render = &config.frozen_render_config;
        let question = change
            .validated_question(render.get("wire_mode").is_some_and(Value::is_string))
            .ok()??;
        let started_scope = start
            .scope
            .as_ref()
            .map(|scope| serde_json::from_value(scope.clone()))
            .transpose()
            .ok()?;
        if question.scope != started_scope
            || question.model != config.model.model_id
            || (question.provider != config.model.provider_module_id
                && question.provider != config.billed_provider())
            || question
                .admission
                .params
                .service_tier
                .as_deref()
                .is_some_and(|tier| tier != broca_protocol::frozen_service_tier(render))
        {
            return None;
        }
        Some(Saved::Ready(Box::new(SavedRecheck {
            admission: question.admission,
            model_return: true,
            started_scope: Ok(started_scope),
            provider_call_started: run.provider_call_started,
            pause_seq: None,
        })))
    };
    Some(read().unwrap_or(Saved::Unusable))
}

fn from_pause(
    seq: u64,
    pause: &Pause,
    run: Option<&Run>,
    prior: Option<&PriorRunView>,
) -> (bool, Option<Saved>) {
    let spend = pause.spend_limit.as_deref();
    let is_admission =
        spend.is_some_and(|spend| spend.question == SpendLimitQuestion::RoutingAdmission);
    let Some((run, start)) = run.and_then(|run| Some((run, run.start.as_ref()?))) else {
        if pause.routing_admission.is_some()
            || spend.is_some_and(|spend| is_admission && spend.request_id != pause.run_id)
        {
            return unusable();
        }
        return (is_admission, None);
    };
    let Ok(marker) = start.queued_placement_id() else {
        return unusable();
    };
    if marker.is_some()
        && (pause.reason != broca_protocol::PauseReason::SpendLimit || spend.is_none())
    {
        return unusable();
    }
    let render = prior.map_or(&Value::Null, |prior| &prior.config.frozen_render_config);
    let admission = match pause.validated_routing_admission_for_start(start, render) {
        Ok(Some(admission)) => admission,
        Ok(None) => return (is_admission, None),
        Err(_) => return unusable(),
    };
    let Some(prior) = prior else {
        return unusable();
    };
    let frozen_tier = broca_protocol::frozen_service_tier(&prior.config.frozen_render_config);
    let can_change_decision = prior.moved && (marker.is_none() || run.refrozen_auth.is_some());
    // A readmission after an account move asks a new question. Only the original
    // admission must match the decision (including its absence) on the run start.
    // Either request can omit the tier during negotiation. An explicit tier must
    // match the run: only routing's answer can lower it, not the saved question.
    if !(can_change_decision || admission.params.decision_id == start.route_decision_id)
        || admission
            .params
            .service_tier
            .as_deref()
            .is_some_and(|tier| tier != frozen_tier)
    {
        return unusable();
    }
    (
        true,
        Some(Saved::Ready(Box::new(SavedRecheck {
            model_return: false,
            admission,
            started_scope: start
                .scope
                .as_ref()
                .map(|scope| serde_json::from_value(scope.clone()))
                .transpose()
                .map_err(|_| ()),
            provider_call_started: run.provider_call_started,
            pause_seq: Some(seq),
        }))),
    )
}

impl LiveLoopExecutor {
    /// Ask routing the saved admission again. A changed spending placement ends the turn;
    /// unusable evidence or a scope without its own route still leaves the turn waiting.
    pub(super) async fn replay_saved(
        &self,
        req: &broca_core::RunRequest,
        saved: &Saved,
        budget: Option<&broca_session_loop::spend_limit::RunBudget>,
        model_list: &AdmissionList,
    ) -> Result<AccountChoice, RunError> {
        let waiting = |why: &str| {
            tracing::warn!(target: "accounts", run_id = %req.run_id.0, why,
                "the spending recheck did not ask routing; the run keeps waiting on its pause");
            Ok(AccountChoice::NotApplicable)
        };
        let Saved::Ready(saved) = saved else {
            return waiting("its saved admission is invalid");
        };
        if req.route_decision_id.is_some()
            && saved.admission.params.decision_id != req.route_decision_id
        {
            return waiting("its saved admission asks about another decision");
        }
        let (Some(vault), Some(routing)) = (self.vault.as_ref(), self.routing.as_ref()) else {
            return waiting("routing or the vault is not configured");
        };
        if self.provider_base_url.is_some() {
            return waiting("a test endpoint replaces the provider");
        }
        if !same_scope(&saved.started_scope, req.scope.as_ref()) {
            return waiting("its scope is missing or no longer the one it started under");
        }
        let routing = routing.for_session(&self.plane, &req.session, req.scope.as_ref());
        if req.scope.is_some() && matches!(routing, Cow::Borrowed(_)) {
            return waiting("its scope has no route of its own");
        }
        // A recheck runs only once a minute. Don't start a background refresh now and
        // then find the result stale again at the next recheck.
        if Arc::clone(vault).listing().await.is_none()
            || !matches!(vault.listing.get(), Some((_, false)))
        {
            return waiting("the vault has no current listing");
        }
        if let Some(decline) = saved
            .pause_seq
            .zip(budget)
            .and_then(|(seq, budget)| take_saved_admission_decline(&saved.admission, seq, budget))
        {
            return Err(RunError::from(decline));
        }
        // This read also pins the list that a lower approved level is applied from. A refresh
        // that ends while routing decides must not take the run's own list away from it.
        let catalog = model_list.read().ok();
        let catalog_serves =
            move |id: &str| catalog.is_some_and(|catalog| catalog.serves_provider(id));
        replay_saved_admission(
            &routing,
            &saved.admission,
            &vault.listing,
            &catalog_serves,
            budget,
        )
        .await
        .map_err(RunError::from)
    }
}

/// The run's recorded render config at the service level routing approved, when that is lower
/// than the level the run froze; `None` when it is the same. An error means the approved level
/// can't be reproduced safely, and the run keeps waiting.
pub(super) fn approved_render(
    saved: &Saved,
    choice: &AccountChoice,
    prior: Option<&PriorRunView>,
    model_list: &AdmissionList,
) -> Result<Option<FrozenRenderConfig>, String> {
    let (
        Saved::Ready(saved),
        AccountChoice::Routed {
            service_tier_chosen: Some(level),
            method,
            ..
        },
        Some(prior),
    ) = (saved, choice, prior)
    else {
        return Ok(None);
    };
    let mut frozen = decode_recorded_render_config(&prior.config)?;
    let provider = prior
        .config
        .served_provider
        .as_deref()
        .unwrap_or(prior.config.model.provider_module_id.as_str());
    // A service tier belongs to the account's own provider id, not to the catalog's vendor.
    let account_provider = prior
        .config
        .account_route
        .as_ref()
        .map_or(prior.config.model.provider_module_id.as_str(), |route| {
            route.provider.as_str()
        });
    let route = TierRoute::new(
        account_provider,
        None,
        frozen.family_id,
        *method != broca_module_serve::AuthMethod::Gateway,
    );
    let changed = broca_catalog::live::apply_approved_service_tier(
        model_list.for_run(&prior.config),
        &mut frozen,
        level,
        saved.admission.base_wire_model_id.as_deref(),
        route,
        provider,
        prior.config.model.model_id.as_str(),
    )?;
    // Requests already went out at the frozen level: a later one at another level would change
    // the run's bytes mid-conversation, however the resume's other checks treat a lower cap.
    if changed && saved.provider_call_started {
        return Err("the run already called its provider at the level it froze".into());
    }
    // A request with a decision id and no tier asked for the level its decision fixed, which is
    // the level the run froze; an answer naming another level is not that decision's.
    let params = &saved.admission.params;
    if changed && params.service_tier.is_none() && params.decision_id.is_some() {
        return Err("the decision's level is not the level the run froze".into());
    }
    Ok(changed.then_some(frozen))
}

/// The output and context bounds routing approved with the account, which the run takes where
/// they are stricter than what it froze.
pub(super) fn approved_limits(
    choice: &AccountChoice,
) -> Option<&cortexkit_role_routing::limits::ResolvedLimits> {
    match choice {
        AccountChoice::Routed { limits, .. } => limits.as_deref(),
        _ => None,
    }
}

/// A spending pause can precede the very first vault read. In that case the recorded address
/// belongs to the catalog provider, not the gateway. Bind the approved key and its address
/// together before the resume batch. Never move a previously bound request to another URL.
fn bind_gateway(
    saved: &Saved,
    prior: Option<&PriorRunView>,
    render: &mut Option<FrozenRenderConfig>,
    address: &str,
) -> Option<()> {
    let (Saved::Ready(saved), Some(prior)) = (saved, prior) else {
        return None;
    };
    if render.is_none() {
        *render = Some(decode_recorded_render_config(&prior.config).ok()?);
    }
    let frozen = render.as_mut()?;
    if frozen.base_url.as_deref() != Some(address) {
        if saved.provider_call_started || prior.config.auth_selection.is_some() {
            return None;
        }
        frozen.base_url = Some(address.to_owned());
    }
    Some(())
}

/// An unusable sign-in leaves the run waiting on its spending pause, without another pause.
pub(super) fn waiting_unless_ready(
    decided: Result<AuthResolution, RunError>,
    run_id: &str,
    saved: &Saved,
    prior: Option<&PriorRunView>,
    render: &mut Option<FrozenRenderConfig>,
) -> Option<AuthResolution> {
    match decided {
        Ok(resolution) if resolution.pause.is_none() && resolution.selection.is_some() => {
            if let AuthMode::Gateway { endpoint, .. } = &resolution.mode {
                if bind_gateway(saved, prior, render, &endpoint.base_url).is_none() {
                    tracing::warn!(target: "accounts", run_id,
                        "the gateway address does not match the recorded request; the run keeps waiting");
                    return None;
                }
            }
            Some(resolution)
        }
        _ => {
            tracing::warn!(target: "accounts", run_id,
                "the account routing approved could not be signed in; the run keeps waiting on \
                 its spending pause");
            None
        }
    }
}

/// The resolution of a run that keeps waiting: no credential is read or sent.
pub(super) fn waiting_resolution(method: Option<broca_module_serve::AuthMethod>) -> AuthResolution {
    AuthResolution {
        mode: AuthMode::None,
        pause: None,
        selection: None,
        method,
        project_id: None,
        account_id: None,
        record_version: None,
        in_run_refresh: None,
        credential_hosts: Default::default(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use broca_session_store::record::{Pause, RoutingAdmission, SpendLimitPause};
    use serde_json::json;

    /// A paused run that froze Ultrafast on OpenAI Chat.
    fn prior() -> PriorRunView {
        let mut frozen = broca_provider::families::frozen_config_for_family(
            broca_catalog::live::WireFamilyId::OpenAiChat,
            "example-model",
        );
        frozen.service_tier = Some("ultrafast".into());
        let config = serde_json::from_value(json!({
            "model": broca_protocol::request::ModelHandle::new("openai", "example-model"),
            "tools": [],
            "tool_choice": broca_protocol::request::ToolChoice::default(),
            "generation": broca_protocol::request::GenerationConfig::default(),
            "response_format": broca_protocol::request::ResponseFormat::default(),
            "context_epoch": 0,
            "renderer_version": frozen.renderer_version,
            "frozen_render_config": frozen,
        }))
        .unwrap();
        PriorRunView {
            run_id: broca_protocol::RunId("example-run".into()),
            config,
            idle: false,
            moved: true,
            records_account_change: false,
            routed_limits: true,
        }
    }

    fn saved(provider_call_started: bool) -> Saved {
        let params = json!({
            "provider": "openai", "model": "example-model", "affinity_model": "example-model",
            "conversation_key": "example-key", "admission_id": "example-run", "mode": "admit",
            "caller": {"runner": "broca"}, "initial_input_bytes": 10,
            "initial_input_estimated": true, "hold_wait_max_s": 0, "service_tier": "ultrafast",
            "candidates": {"view_digest": "example-view",
                "accounts": [{"account_id": "apikey:a", "credential_id": "apikey:a"}]},
        });
        let envelope = json!({"params": params, "auth_method": "apikey",
            "conversation_key_source": "caller"});
        let pause = Pause {
            run_id: "example-run".into(),
            reason: broca_protocol::PauseReason::SpendLimit,
            ts_ms: None,
            error: None,
            account_limit: None,
            spend_limit: Some(Box::new(SpendLimitPause {
                detail: serde_json::from_value(json!({"limit": {"scope": "overall",
                    "period": "day", "limit_nanos": 20, "spent_nanos": 20, "resets_at_ms": 30}}))
                .unwrap(),
                request_id: "example-run".into(),
                question: SpendLimitQuestion::RoutingAdmission,
            })),
            unsettled: None,
            routing_admission: Some(Box::new(
                RoutingAdmission::from_json(envelope, "example-run", false).unwrap(),
            )),
        };
        Saved::Ready(Box::new(SavedRecheck {
            model_return: false,
            admission: pause.validated_routing_admission(false).unwrap().unwrap(),
            started_scope: Ok(None),
            provider_call_started,
            pause_seq: None,
        }))
    }

    fn approved(level: &str) -> AccountChoice {
        AccountChoice::Routed {
            account_id: "apikey:a".into(),
            credential_id: "apikey:a".into(),
            method: broca_module_serve::AuthMethod::ApiKey,
            decision: serde_json::from_value(json!({"path": "routed"})).unwrap(),
            admission_valid_until_ms: None,
            view_digest: "example-view".into(),
            service_tier_chosen: Some(level.into()),
            budget_hold: None,
            limits: None,
        }
    }

    /// A run that already sent at its frozen level, such as a moved run paused again at a
    /// spending limit, never changes level on replay, even where a lower output cap would let
    /// the resume's drift check through. It keeps waiting instead; the same level still runs.
    #[test]
    fn a_run_that_already_called_its_provider_never_changes_level_on_replay() {
        let prior = prior();
        assert!(approved_render(
            &saved(true),
            &approved("standard"),
            Some(&prior),
            &AdmissionList::default()
        )
        .is_err());
        assert!(approved_render(
            &saved(true),
            &approved("ultrafast"),
            Some(&prior),
            &AdmissionList::default()
        )
        .unwrap()
        .is_none());
        let stepped = approved_render(
            &saved(false),
            &approved("standard"),
            Some(&prior),
            &AdmissionList::default(),
        )
        .unwrap()
        .expect("an unsent run steps down");
        assert_eq!(stepped.service_tier.as_deref(), Some("default"));
    }
}

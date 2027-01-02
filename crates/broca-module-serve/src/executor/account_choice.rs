//! How the account of a run is chosen: which runs ask routing, and what they ask it.

use std::borrow::Cow;
use std::sync::Arc;

use broca_core::RunError;
use broca_module_serve::account_routing::{AccountChoice, SPEND_LIMIT_REACHED};
use broca_module_serve::AuthMethod;
use broca_protocol::AuthRequest;

use super::{latest_listing, AdmissionList, LiveLoopExecutor, FALLBACK_METHOD};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum EpisodeAuthContext {
    FreshSession,
    NewEpisode,
    Resume,
}

pub(super) fn episode_auth_context(
    fresh_episode: bool,
    session_has_prior_episode: bool,
) -> EpisodeAuthContext {
    if !fresh_episode {
        EpisodeAuthContext::Resume
    } else if session_has_prior_episode {
        EpisodeAuthContext::NewEpisode
    } else {
        EpisodeAuthContext::FreshSession
    }
}

pub(super) fn caller_auth_for_episode(
    auth: Option<&AuthRequest>,
    context: EpisodeAuthContext,
) -> Result<(Option<AuthMethod>, Option<&str>), RunError> {
    let Some(auth) = auth else {
        return Ok((None, None));
    };
    if context == EpisodeAuthContext::Resume {
        return Err(RunError::Config(
            "auth pin refused: this send is a genuine resume of an unfinished episode; \
                 a fresh run (a new session or a new episode after the prior episode finishes) \
                 would honor the pin"
                .into(),
        ));
    }
    let method = AuthMethod::from_token(&auth.method).ok_or_else(|| {
        RunError::Config(format!(
            "unknown auth method '{}'; accepted methods are 'apikey', 'oauth', \
                 'antigravity', and 'chatgpt'",
            auth.method
        ))
    })?;
    Ok((Some(method), auth.account.as_deref()))
}

pub(super) fn preserve_billing_vault_snapshot(
    selection: &mut Option<broca_core::AuthSelection>,
    frozen: Option<&broca_core::AuthSelection>,
) {
    if let (Some(selection), Some(frozen)) = (selection, frozen) {
        selection.billing_vault_facts = frozen.billing_vault_facts.clone();
    }
}

/// Whether a resumed run asks routing for its account again. A run that never moved resumes
/// on the account it froze without asking, as every resume does. A run that moved to another
/// account at a quota wall asks only when routing serves continuation: then routing answers a
/// moved run's repeated admission with the run's current account. Any other router answers
/// with the run's original decision, the account at its wall, so the run keeps the account
/// from its own record. `routing_serves_continuation` is true only when routing declares
/// `account_continue_resume` and `account_continue`; unknown counts as false.
///
/// Only a resume that can record a change of account asks (`records_account_change`: a
/// sign-in or restart pause), since a resume that sent on another account without recording
/// it would bill and report the old one. A run waiting on a held tool call, a plain resume
/// after a crash, and a timed pause on its account's limit (which may only continue on its
/// own account) keep the account they recorded.
pub(super) fn resume_asks_routing(
    moved: bool,
    records_account_change: bool,
    routing_serves_continuation: bool,
) -> bool {
    moved && records_account_change && routing_serves_continuation
}

/// A moved run can replace its frozen account only with a routed offer. An unusable answer
/// clears `resume_asks`, so credential resolution and reporting keep the recorded account.
/// A spending limit, a changed placement or a withdrawn list still applies to the recorded account.
/// When the request wasn't a resume, its admission result passes through unchanged.
pub(super) fn resumed_choice(
    chosen: Result<AccountChoice, RunError>,
    resume_asks: &mut bool,
    run_id: &broca_protocol::RunId,
    caller_decided: bool,
) -> Result<AccountChoice, RunError> {
    match chosen {
        Err(RunError::AccountSelectionRefused(refusal))
            if refusal.routing_code == SPEND_LIMIT_REACHED
                || refusal.spending_placement_changed() =>
        {
            Err(RunError::AccountSelectionRefused(refusal))
        }
        // A refusal is not an outage. When routing has refused a caller-owned admission,
        // a previously granted account cannot override that answer.
        Err(refusal @ RunError::AccountSelectionRefused(_)) if caller_decided => Err(refusal),
        Ok(AccountChoice::AuthRequired(_)) if caller_decided && *resume_asks => Err(
            RunError::RoutingUnavailable(broca_core::RoutingUnavailable::unreachable()),
        ),
        Err(withdrawn @ RunError::CatalogWithdrawn(_)) => Err(withdrawn),
        Ok(routed @ AccountChoice::Routed { .. }) => Ok(routed),
        unusable if *resume_asks => {
            let answer = match &unusable {
                Ok(AccountChoice::AuthRequired(_)) => "every candidate needs a sign-in".into(),
                Ok(AccountChoice::Static(_)) => "a static pick, not routing's choice".into(),
                Ok(_) => "no choice".into(),
                Err(error) => error.to_string(),
            };
            tracing::warn!(
                target: "accounts",
                run_id = %run_id.0,
                answer = %answer,
                "routing gave the resumed run no account; it keeps the account it recorded"
            );
            *resume_asks = false;
            Ok(AccountChoice::NotApplicable)
        }
        chosen => chosen,
    }
}

/// A resume can use a prior grant of this run, not a local pick that happened to be recorded.
/// Once a move is recorded, the serving decision can differ from the caller's original decision.
pub(super) fn recorded_grant(
    selection: &broca_core::AuthSelection,
    run_id: &str,
    caller_decision: &str,
    moved: bool,
) -> bool {
    selection.auth_method.is_some()
        && selection.resolved_credential_id.as_deref() == Some(selection.credential_id.as_str())
        && selection.account_decision.as_ref().is_some_and(|grant| {
            grant.path == broca_records::record::ACCOUNT_DECISION_ROUTED
                && grant
                    .admission_id
                    .as_deref()
                    .is_some_and(|id| broca_records::admission_id::is_of_run(id, run_id))
                && grant
                    .decision_id
                    .as_deref()
                    .is_some_and(|id| !id.trim().is_empty() && (moved || id == caller_decision))
        })
}

pub(super) struct EpisodeAccountPreference<'a> {
    pub(super) pin: (Option<AuthMethod>, Option<&'a str>),
    pub(super) pool: Option<&'a str>,
    pub(super) credential_id: Option<&'a str>,
    pub(super) reuse: Option<(
        &'a broca_session_store::fold::operations::Run,
        Option<&'a broca_records::record::RunConfig>,
        Option<&'a broca_core::Clock>,
    )>,
    /// On a moved session's first run here, the credential its last run used (see
    /// `RunControl::moved_here`).
    pub(super) warm_credential: Option<&'a str>,
    /// The id that a run which already started had its account admitted under.
    pub(super) admission_id: Option<&'a str>,
    /// Only a recorded account change allows a different serving decision on resume.
    pub(super) moved: bool,
    pub(super) first_step: Option<(
        &'a super::first_step_price::History<'a>,
        Option<&'a broca_records::record::RunConfig>,
        Option<&'a broca_session_loop::spend_limit::RunBudget>,
    )>,
}

impl LiveLoopExecutor {
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn choose_account_for_episode(
        &self,
        req: &broca_core::RunRequest,
        fresh_episode: bool,
        preference: EpisodeAccountPreference<'_>,
        model_list: &AdmissionList,
        conversation: (Option<&str>, Option<&str>),
        hold_cap: broca_module_serve::account_routing::AccountHoldCap,
        service_tier: Option<&str>,
    ) -> (
        Result<AccountChoice, RunError>,
        Option<Box<broca_module_serve::account_routing::RefusedAdmission>>,
    ) {
        if !fresh_episode || self.provider_base_url.is_some() {
            return (Ok(AccountChoice::NotApplicable), None);
        }
        let (Some(vault), Some(routing)) = (self.vault.as_ref(), self.routing.as_ref()) else {
            return (Ok(AccountChoice::NotApplicable), None);
        };
        let (pinned_method, pinned_account) = preference.pin;
        let Some(listing) = latest_listing(Arc::clone(vault)).await else {
            return (Err(RunError::CredentialsUnavailable), None);
        };
        let (conversation_key, inherited_conversation_key) = conversation;
        let static_credential = broca_module_serve::auth_routing::resolve_credential_id(
            req.model.provider_module_id.as_str(),
            pinned_method,
            pinned_account,
            &vault.methods,
            FALLBACK_METHOD,
        );
        let initial_input_bytes = serde_json::to_vec(&req.input)
            .map(|bytes| bytes.len() as u64)
            .unwrap_or_default();
        let send = model_list.send();
        if let Some(Err(error)) = send.map(|send| send.is_wanted()) {
            return (Err(error), None);
        }
        let began = tokio::time::Instant::now();
        let deadline = began
            + send.map_or(
                broca_module_serve::account_routing::ADMISSION_BUDGET,
                |send| send.routing_left(),
            );
        // With no catalog loaded no provider is a catalog provider, so a key listing no
        // provider ids belongs to none: it is left out rather than offered on a guess.
        let catalog = model_list.read().ok();
        let catalog_serves =
            move |id: &str| catalog.is_some_and(|catalog| catalog.serves_provider(id));
        let routing = match preference.admission_id {
            Some(id) => routing.for_started_run(&req.run_id.0, id, preference.moved),
            None => Cow::Owned(match send {
                Some(send) => send.routing_for_send(routing),
                None => routing.for_unstarted_run(),
            }),
        };
        let routing = routing.for_session(&self.plane, &req.session, req.scope.as_ref());
        let ask = async {
            let mut refused = None;
            let first_step = if let Some((facts, last_config, budget)) =
                preference.first_step.filter(|_| {
                    preference.admission_id.is_none()
                        && !broca_module::completion_session::is_completion_session(&req.session)
                }) {
                if routing.prices_first_step(deadline).await {
                    let mut estimate = facts.estimate(req, last_config);
                    if let Some(budget) = budget.filter(|_| facts.ordinary_payer()) {
                        estimate.names_run = budget.names_approval_run(deadline).await;
                    }
                    Some(estimate)
                } else {
                    None
                }
            } else {
                None
            };
            let chosen = broca_module_serve::account_routing::choose_account_with_first_step(
                &routing,
                broca_module_serve::account_routing::ChoiceInputs {
                    catalog_serves: &catalog_serves,
                    account_route: req.account_route.as_ref(),
                    decision_id: req.route_decision_id.as_deref(),
                    service_tier,
                    pool: preference.pool,
                    credential_id: preference.credential_id,
                    conversation_key,
                    inherited_conversation_key,
                    static_credential: &static_credential,
                    caller_named_account: pinned_account.is_some(),
                    model: req.model.model_id.as_str(),
                    session: &req.session,
                    send_id: req.send_id.as_deref(),
                    run_id: &req.run_id.0,
                    initial_input_bytes,
                    hold_cap,
                    head_turn: req.head_turn,
                    warm_credential: preference.warm_credential,
                },
                async { Some(listing) },
                deadline,
                preference.reuse.map(|(previous, previous_config, clock)| {
                    broca_module_serve::account_routing::AccountReuse {
                        previous,
                        previous_config,
                        caller_method: pinned_method,
                        clock,
                        listing: &vault.listing,
                    }
                }),
                &mut refused,
                (first_step, req.refuse_spend_limit),
            )
            .await;
            (chosen, refused)
        };
        let answer = match send {
            Some(send) if preference.admission_id.is_none() => send.wait_for_routing(ask).await,
            _ => Ok(ask.await),
        };
        if let Some(send) = send {
            send.routing_answered(began);
        }
        match answer {
            Ok((chosen, refused)) => (chosen.map_err(RunError::from), refused),
            Err(error) => (Err(error), None),
        }
    }
}

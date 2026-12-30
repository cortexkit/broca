use super::{
    decode_recorded_render_config, routed_account_matches, AccountChoice, AuthResolution,
    EpisodeHistory, PriorRunView,
};
use broca_core::{AuthSelection, RunRequest};
use broca_provider::wire::FrozenRenderConfig;
use broca_records::account_identity::{same_account, selection_uses_oauth};
use broca_records::record::{RouteLimits, RunConfig};
use broca_session_store::fold::operations::Run;
use cortexkit_role_routing::limits::ResolvedLimits;

pub(super) fn switched_limits<'a>(
    choice: &'a AccountChoice,
    prior: Option<&PriorRunView>,
    resolution: &AuthResolution,
    recorded: Option<&AuthSelection>,
    can_switch: bool,
) -> Option<&'a ResolvedLimits> {
    let AccountChoice::Routed { limits, method, .. } = choice else {
        return None;
    };
    if !can_switch || !prior.is_some_and(|prior| prior.routed_limits) || resolution.pause.is_some()
    {
        return None;
    }
    let previous = recorded?.account_ref.as_deref()?;
    let current = resolution.selection.as_ref()?.account_ref.as_deref()?;
    if routed_account_matches(*method, previous, current) {
        None
    } else {
        limits.as_deref()
    }
}

pub(super) fn lower_output(frozen: &mut FrozenRenderConfig, offered: u64) -> bool {
    if offered >= u64::from(frozen.max_output_tokens) {
        return false;
    }
    // The frozen value is already a u32; an offer can only lower it.
    frozen.max_output_tokens = offered as u32;
    frozen.bound_fallback_limits(Some(frozen.max_output_tokens), None);
    true
}

pub(super) fn bound_moved(
    config: &mut RunConfig,
    limits: Option<&ResolvedLimits>,
) -> Result<(), String> {
    let output = limits
        .and_then(|limits| limits.output_tokens)
        .filter(|&offered| {
            config.frozen_render_config["max_output_tokens"]
                .as_u64()
                .is_some_and(|frozen| offered < frozen)
        });
    let window = lower_window(config.context_limit, limits);
    if output.is_some() || window.is_some() {
        let mut render = decode_recorded_render_config(config)?;
        if let Some(output) = output {
            lower_output(&mut render, output);
        }
        render.bound_fallback_limits(None, window);
        config.frozen_render_config = serde_json::to_value(render)
            .map_err(|error| format!("the lowered render config: {error}"))?;
        if let Some(window) = window {
            config.context_limit = Some(window);
        }
    }
    Ok(())
}

fn lower_window(frozen: Option<u64>, limits: Option<&ResolvedLimits>) -> Option<u64> {
    limits
        .and_then(|limits| limits.context_tokens)
        .filter(|offered| frozen.is_none_or(|frozen| *offered < frozen))
}

/// Lower only the bounds routing changed on a switch. Leave same-account resumes alone.
pub(super) fn bound_switched(
    frozen: Option<&mut FrozenRenderConfig>,
    prior: Option<&PriorRunView>,
    limits: Option<&ResolvedLimits>,
) -> (bool, Option<u64>) {
    let Some(frozen) = frozen else {
        return (false, None);
    };
    let output = limits
        .and_then(|limits| limits.output_tokens)
        .is_some_and(|output| lower_output(frozen, output));
    let window = lower_window(prior.and_then(|prior| prior.config.context_limit), limits);
    frozen.bound_fallback_limits(None, window);
    (output, window)
}

/// Whether `run` ended on another account, `now`, than its start chose. A run that waited at a
/// spending limit before it had any account counts too.
fn changed_account(run: &Run, now: Option<&AuthSelection>) -> bool {
    if run.refrozen_auth.is_none() {
        return false;
    }
    let started = run
        .start
        .as_ref()
        .and_then(|start| start.auth_selection.as_ref()?.get("account_ref")?.as_str());
    let Some((started, now, account)) = started
        .zip(now)
        .and_then(|(started, now)| Some((started, now, now.account_ref.as_deref()?)))
    else {
        return true;
    };
    started != account && !(selection_uses_oauth(now) && same_account(started, account))
}

/// Routing's own limits for the account the session's last run ended on, for a run of the same
/// model that keeps it. The last caller's limits are left out: they counted for that run only.
/// They stay in after a change of account, where nothing else tells what the account allows.
fn kept_limits(req: &RunRequest, history: &EpisodeHistory<'_>) -> RouteLimits {
    let last = history
        .prior_folded_run
        .zip(history.last_config)
        .filter(|(_, config)| config.model == req.model);
    let Some((run, config)) = last else {
        return RouteLimits::default();
    };
    let Some(start) = run.start.as_ref().filter(|start| start.has_routed_limits()) else {
        return RouteLimits::default();
    };
    let output = config.frozen_render_config["max_output_tokens"].as_u64();
    if changed_account(run, config.auth_selection.as_ref()) {
        // The start keeps the limits of the account it chose. Those of the new account lowered the
        // run's where they were tighter, so the new account allows what the run ended with.
        return RouteLimits {
            context_tokens: config.context_limit,
            output_tokens: output,
        };
    }
    let frozen = RouteLimits::from_frozen(
        config.context_limit,
        output,
        config.generation.max_output_tokens,
    );
    let Some(own) = start.route_limits() else {
        return frozen;
    };
    // After its start a run only ever takes lower limits.
    RouteLimits {
        context_tokens: run.refrozen_context_limit().or(own.context_tokens),
        output_tokens: own
            .output_tokens
            .into_iter()
            .chain(frozen.output_tokens)
            .min(),
    }
}

#[derive(Default)]
pub(super) struct AdmissionLimits<'a> {
    /// The limits the run freezes: routing's, lowered by the caller's.
    pub(super) context: Option<u64>,
    pub(super) output: Option<u32>,
    /// Routing's limits without the caller's.
    own: RouteLimits,
    routed: Option<&'a ResolvedLimits>,
}

impl<'a> AdmissionLimits<'a> {
    pub(super) fn fresh(
        req: &RunRequest,
        choice: &'a AccountChoice,
        history: &EpisodeHistory<'_>,
    ) -> Self {
        let routed = match choice {
            AccountChoice::Routed { limits, .. } => limits.as_deref(),
            _ => None,
        };
        let mut own = match (choice, routed) {
            (AccountChoice::Reused(..), _) => kept_limits(req, history),
            (_, Some(limits)) => RouteLimits {
                context_tokens: limits.context_tokens,
                output_tokens: limits.output_tokens,
            },
            _ => RouteLimits::default(),
        };
        let bound = own.output_tokens.and_then(|output| {
            match u32::try_from(output) {
                Ok(output) => Some(output),
                Err(_) => {
                    tracing::warn!(target: "accounts", session = %broca_core::session_addr(&req.session),
                        output_tokens = output, "route.account_for output is outside the renderer's token range");
                    None
                }
            }
        });
        own.output_tokens = bound.map(u64::from);
        let context = own.context_tokens.map(|window| {
            req.context_limit
                .map_or(window, |caller| caller.min(window))
        });
        let output = bound.map(|bound| {
            req.generation
                .max_output_tokens
                .map_or(bound, |caller| u64::from(bound).min(caller) as u32)
        });
        Self {
            context,
            output,
            own,
            routed,
        }
    }

    /// Routing's own limits, for the run's start to keep: only when the caller gave a limit and
    /// the ones the run freezes would tell the next run something else.
    pub(super) fn hidden_by_caller(
        &self,
        req: &RunRequest,
        context_limit: Option<u64>,
        provider: &broca_catalog::live::ProviderResolution,
    ) -> Option<RouteLimits> {
        let caller_output = req.generation.max_output_tokens;
        if req.context_limit.is_none() && caller_output.is_none() {
            return None;
        }
        let output = provider.provider.render_config_blob()["max_output_tokens"].as_u64();
        let shown = RouteLimits::from_frozen(context_limit, output, caller_output);
        (shown != self.own).then_some(self.own)
    }

    pub(super) fn log(
        &self,
        req: &RunRequest,
        context_limit: Option<u64>,
        provider: &broca_catalog::live::ProviderResolution,
    ) {
        tracing::debug!(target: "accounts", session = %broca_core::session_addr(&req.session),
            run_id = %req.run_id.0,
            output_tokens = ?provider.provider.render_config_blob()["max_output_tokens"].as_u64(),
            context_tokens = ?context_limit,
            source = ?self.routed.map(|limits| &limits.source), "froze run token limits");
    }
}

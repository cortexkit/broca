use super::{
    decode_recorded_render_config, routed_account_matches, AccountChoice, AuthResolution,
    EpisodeHistory, PriorRunView,
};
use broca_core::{AuthSelection, RunRequest};
use broca_provider::wire::FrozenRenderConfig;
use broca_records::record::RunConfig;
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

pub(super) fn bound_moved_output(
    config: &mut RunConfig,
    limits: Option<&ResolvedLimits>,
) -> Result<(), String> {
    if let Some((offered, frozen)) = limits
        .and_then(|limits| limits.output_tokens)
        .zip(config.frozen_render_config["max_output_tokens"].as_u64())
    {
        if offered < frozen {
            let mut render = decode_recorded_render_config(config)?;
            lower_output(&mut render, offered);
            config.frozen_render_config = serde_json::to_value(render)
                .map_err(|error| format!("the lowered render config: {error}"))?;
        }
    }
    Ok(())
}

#[derive(Default)]
pub(super) struct AdmissionLimits<'a> {
    pub(super) context: Option<Option<u64>>,
    pub(super) output: Option<u32>,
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
        let reused = history.last_config.filter(|config| {
            matches!(choice, AccountChoice::Reused(..)) && config.model == req.model
        });
        let context = reused
            .map(|config| config.context_limit)
            .or_else(|| routed.and_then(|limits| limits.context_tokens).map(Some))
            .map(|window| {
                window.map(|window| {
                    req.context_limit
                        .map_or(window, |caller| caller.min(window))
                })
            });
        let routed_output = routed.and_then(|limits| limits.output_tokens).and_then(|output| {
            match u32::try_from(output) {
                Ok(output) => Some(output),
                Err(_) => {
                    tracing::warn!(target: "accounts", session = %broca_core::session_addr(&req.session),
                        output_tokens = output, "route.account_for output is outside the renderer's token range");
                    None
                }
            }
        });
        let inherited_output = reused
            .and_then(|config| config.frozen_render_config["max_output_tokens"].as_u64())
            .and_then(|output| u32::try_from(output).ok());
        let output = routed_output.or(inherited_output).map(|bound| {
            req.generation
                .max_output_tokens
                .map_or(bound, |caller| u64::from(bound).min(caller) as u32)
        });
        Self {
            context,
            output,
            routed,
        }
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

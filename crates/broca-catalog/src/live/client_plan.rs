//! A `client`-mode episode's refusal fallback plan, frozen at admission.

use super::*;

/// Freeze a `client`-mode episode's fallback plan: each target its model's table entry names,
/// frozen as [`freeze_refusal_fallback`] freezes a single fallback, and the routes over the
/// targets that froze. An episode whose model has no table entry, that has no Claude Code
/// persona (whose requests name the fallback beta), or none of whose targets froze, is left
/// as it is: no mode, no plan, so its bytes are those of an episode with no fallback.
pub(super) fn freeze_client_fallback_plan(
    frozen: &mut FrozenRenderConfig,
    catalog: &crate::CatalogSnapshot,
    provider_id: &str,
    model_id: &str,
    auth_method: Option<AuthMethod>,
    opts: &ResolveOptions,
    max_tokens_for: &dyn Fn(Option<u64>, Option<u64>) -> u32,
) {
    use broca_core::refusal_fallback::{client_fallback_routes, CLIENT_FALLBACK_PROVIDER};
    let Some(routes) = client_fallback_routes(model_id) else {
        return;
    };
    if provider_id != CLIENT_FALLBACK_PROVIDER || frozen.claude_code_persona.is_none() {
        return;
    }
    let mut targets: Vec<broca_provider::wire::RefusalFallbackConfig> = Vec::new();
    let mut refused: Vec<&str> = Vec::new();
    for (_, models) in routes {
        for model in *models {
            if targets.iter().any(|t| t.model.model_id == *model) || refused.contains(model) {
                continue;
            }
            match freeze_refusal_fallback(
                frozen,
                catalog,
                provider_id,
                model_id,
                model,
                auth_method,
                opts,
                max_tokens_for,
            ) {
                Ok(target) => targets.push(target),
                Err(reason) => {
                    tracing::info!(
                        target: "broca::refusal_fallback",
                        source = %format!("{provider_id}/{model_id}"),
                        fallback = %format!("{provider_id}/{model}"),
                        "refusal fallback target not frozen for this episode: {reason}"
                    );
                    refused.push(model);
                }
            }
        }
    }
    let routes: Vec<_> = routes
        .iter()
        .map(
            |(category, models)| broca_provider::wire::RefusalFallbackRoute {
                category: (*category).to_owned(),
                targets: models
                    .iter()
                    .filter(|model| !refused.contains(model))
                    .map(|model| (*model).to_owned())
                    .collect(),
            },
        )
        .filter(|route| !route.targets.is_empty())
        .collect();
    if routes.is_empty() {
        return;
    }
    frozen.refusal_fallback_mode = Some(broca_core::refusal_fallback::RefusalFallbackMode::Client);
    frozen.refusal_fallback_plan = Some(Box::new(broca_provider::wire::RefusalFallbackPlan {
        routes,
        targets,
    }));
}

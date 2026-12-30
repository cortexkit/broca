//! A `client`-mode episode's refusal fallback plan, frozen at admission.

use super::*;

/// Freeze the client-side refusal fallback for a fresh episode: the render config a step the
/// source model refuses is re-sent with, resolved from the same catalog snapshot and options as
/// the source so the fallback speaks for the same account and session.
///
/// `Err` names why the episode is not eligible; the caller then freezes no fallback and the
/// episode renders exactly as it would with the fallback switched off. Eligible only when:
/// - the source is the Anthropic OAuth (identity-lead) shape;
/// - its thinking is either off or echoed across Anthropic models (`AnyAnthropicModel`). Under
///   `SameModelOnly` a switch to another model and back would strip the source's thinking from
///   the middle of history and then restore it, which invalidates the thinking after it;
/// - the fallback is another served chat model of the same provider, on the same wire family,
///   with the same system-prompt policy and an eligible thinking policy of its own;
/// - structured output, decided for the fallback model, is exactly the source's decision, so
///   the transcript's submit tool cannot change shape mid-run.
///
/// The fallback keeps the source's endpoint, cache policy, prompt-cache key and Claude Code
/// persona; the caller's variant and service tier carry over by name only where the fallback
/// row offers them; its output cap comes from its own catalog limits under the caller's cap.
/// The fallback config never carries a fallback of its own, so a fallback cannot chain.
pub(super) fn freeze_refusal_fallback(
    source: &FrozenRenderConfig,
    catalog: &crate::CatalogSnapshot,
    provider_id: &str,
    model_id: &str,
    fallback_model: &str,
    auth_method: Option<AuthMethod>,
    admission: FallbackAdmission<'_>,
) -> Result<broca_provider::wire::RefusalFallbackConfig, String> {
    let FallbackAdmission {
        opts,
        max_tokens_for,
        tier_route,
    } = admission;
    fn thinking_eligible(reasoning: &ReasoningPolicy) -> bool {
        matches!(
            reasoning,
            ReasoningPolicy::None
                | ReasoningPolicy::AnthropicInterleaved {
                    cross_model: CrossModelThinking::AnyAnthropicModel,
                    ..
                }
        )
    }
    let identity_lead = |frozen: &FrozenRenderConfig| {
        frozen.family_id == WireFamilyId::AnthropicMessages
            && matches!(
                frozen.system_prompt,
                SystemPromptPolicy::RequiredIdentityLead { .. }
            )
    };
    if provider_id != "anthropic" || auth_method != Some(AuthMethod::Oauth) {
        return Err("only Anthropic OAuth episodes have a client-side refusal fallback".into());
    }
    if !identity_lead(source) {
        return Err("the episode does not render the Anthropic OAuth identity-lead shape".into());
    }
    if !thinking_eligible(&source.reasoning) {
        return Err(
            "the episode echoes thinking only to the model that produced it (SameModelOnly)".into(),
        );
    }
    if fallback_model == model_id {
        return Err("the fallback is the episode's own model".into());
    }
    if catalog.is_withdrawn(provider_id, fallback_model) {
        return Err("the fallback model was withdrawn upstream".into());
    }
    refuse_non_chat_model(catalog, provider_id, fallback_model)
        .map_err(|error| error.to_string())?;
    let route = if catalog.routing_facts(provider_id, fallback_model).is_some() {
        Some(catalog.resolve_route(provider_id, fallback_model)?)
    } else {
        None
    };
    let (mut provider_spec, model_spec) = catalog
        .model_for_serving(provider_id, fallback_model)
        .ok_or_else(|| "the catalog does not serve the fallback model".to_string())?;
    if let Some((family, api)) = route {
        provider_spec = crate::runtime::serving_provider_spec(provider_id, family, api);
    }
    let family = provider_spec.wire_family;
    if family != source.family_id {
        return Err(format!(
            "the fallback model speaks {family:?}, not the episode's {:?}",
            source.family_id
        ));
    }
    let max_tokens = max_tokens_for(model_spec.limits.max_output, model_spec.limits.context);
    let mut fallback = resolve_frozen(
        &provider_spec,
        &model_spec,
        max_tokens,
        source.renderer_version,
    )
    .map_err(|error| error.to_string())?;
    fallback.preserved_reasoning = catalog.preserved_reasoning(provider_id, fallback_model, family);
    apply_auth_method_quirks(provider_id, auth_method, &mut fallback);
    if fallback.system_prompt != source.system_prompt {
        return Err("the fallback model's system-prompt policy differs from the episode's".into());
    }
    if !thinking_eligible(&fallback.reasoning) {
        return Err("the fallback model echoes thinking only to the model that produced it".into());
    }
    fallback.max_output_tokens = max_tokens;
    fallback.image_notice_labels = source.image_notice_labels;
    fallback.base_url = source.base_url.clone();
    fallback.cache = source.cache.clone();
    fallback.prompt_cache_key = source.prompt_cache_key.clone();
    fallback.claude_code_persona = source.claude_code_persona.clone();
    let catalog_model = format!("{provider_id}/{fallback_model}");
    // A variant the fallback does not offer may be dropped. A logical tier must be preserved
    // on the fallback's own model and quote or that target is ineligible.
    if source.variant.is_some() {
        let mut with_variant = fallback.clone();
        if apply_variant(
            &mut with_variant,
            None,
            opts.variant,
            &catalog_model,
            None,
            Some(&model_spec.reasoning_options),
            model_spec.limits.max_output,
            model_spec.reasoning_default_effort.as_deref(),
            catalog.adaptive_thinking(provider_id, fallback_model, family),
        )
        .is_ok()
        {
            fallback = with_variant;
        }
    }
    if let (Some(route), Some(applied)) = (tier_route, source.service_tier_applied) {
        freeze_route_service_tier(
            &mut fallback,
            route,
            provider_id,
            &catalog_model,
            source.service_tier_requested,
            applied,
            TierModes {
                priced: &catalog.quoted_modes(provider_id, fallback_model),
                wire_ids: &catalog.mode_wire_ids(provider_id, fallback_model),
            },
        )?;
    } else if source.service_tier_request.is_some() || opts.queued_service_tier.is_some() {
        let mut with_tier = fallback.clone();
        if apply_service_tier(
            &mut with_tier,
            TierChoice {
                requested: opts.service_tier,
                queued: opts.queued_service_tier,
                ..Default::default()
            },
            provider_id,
            &catalog_model,
            TierModes {
                priced: &catalog.priced_modes(provider_id, fallback_model),
                wire_ids: &catalog.mode_wire_ids(provider_id, fallback_model),
            },
            tier_route,
        )
        .is_ok()
        {
            fallback = with_tier;
        } else if opts.queued_service_tier.is_some() {
            // A queued abstract tier is fixed for the run; an ineligible fallback must
            // not silently send a request at the fallback model's default tier.
            return Err("fallback cannot apply the queued service_tier_level".into());
        }
    }
    freeze_fallback_schema(
        source,
        &mut fallback,
        opts.structured_output,
        provider_id,
        model_spec.capabilities.structured_output,
    )?;
    if fallback.structured_output != source.structured_output {
        return Err("structured output would render differently on the fallback model".into());
    }
    if source.media.is_some() {
        broca_provider::media_profile::freeze_media_profile_for_compaction(
            &mut fallback,
            &provider_spec,
            &model_spec,
            opts.compaction_media_limits,
        );
    }
    fallback.refusal_fallback = None;
    Ok(broca_provider::wire::RefusalFallbackConfig {
        model: broca_protocol::request::ModelHandle::new(provider_id, fallback_model),
        context_limit: model_spec.limits.context,
        frozen: fallback,
    })
}

#[derive(Clone, Copy)]
pub(super) struct FallbackAdmission<'a> {
    pub(super) opts: &'a ResolveOptions<'a>,
    pub(super) max_tokens_for: &'a dyn Fn(Option<u64>, Option<u64>) -> u32,
    pub(super) tier_route: Option<TierRoute<'a>>,
}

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
    admission: FallbackAdmission<'_>,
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
                admission,
            ) {
                Ok(target) => targets.push(target),
                Err(reason) => {
                    tracing::info!(
                        target: "broca::refusal_fallback",
                        source = %format!("{provider_id}/{model_id}"),
                        fallback = %format!("{provider_id}/{model}"),
                        reason = %reason,
                        "refusal fallback target not frozen for this episode",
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

pub(super) fn freeze_fallback_schema(
    source: &FrozenRenderConfig,
    fallback: &mut FrozenRenderConfig,
    requested: Option<&broca_protocol::structured_output::StructuredOutput>,
    provider_id: &str,
    catalog: CapabilityFlag,
) -> Result<(), String> {
    use broca_protocol::structured_output::{SchemaDelivery, GRAMMAR_TOO_LARGE};

    apply_structured_output(fallback, None, requested, provider_id, catalog)
        .map_err(|error| error.to_string())?;
    // The fallback retries the source request, so it must not re-enable strict delivery.
    // The grammar refusal memo may downgrade the source but have no entry for the fallback
    // model. Carry the downgrade over so both render the same schema delivery.
    let source_downgraded = source
        .structured_output
        .as_ref()
        .and_then(|so| so.reason.as_deref())
        == Some(GRAMMAR_TOO_LARGE);
    if let Some(target) = fallback
        .structured_output
        .as_mut()
        .filter(|so| source_downgraded && so.delivery == SchemaDelivery::Strict)
    {
        target.downgrade_grammar();
    }
    Ok(())
}

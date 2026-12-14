use super::{AuthMethod, ResolutionError, WireFamilyId};

/// The catalog context window a fresh episode of `model` freezes without an explicit limit, as
/// [`super::resolve_catalog_episode_with_client`] and the other fresh resolutions put it in
/// [`super::ProviderResolution::context_limit`], read without resolving a provider: no credential,
/// account or connection is touched. `base_url` is the run's explicit endpoint: for a model the
/// catalog lists it only overrides the catalog's endpoint, as
/// [`super::resolve_catalog_episode_at_base_url`] decides, and for any other model it is opaque
/// (`Ok(None)`). `family_override` is the wire family the run's auth method implies, and
/// `variant` the run's model variant, which a Code Assist route reads. An error is what
/// resolving the run would refuse with first on the way to its limit: a model id that isn't a
/// catalog id, no catalog, a withdrawn model, or one the catalog doesn't serve.
pub fn episode_context_limit(
    model: &str,
    base_url: Option<&str>,
    family_override: Option<WireFamilyId>,
    variant: Option<&str>,
) -> Result<Option<u64>, ResolutionError> {
    let listed = model
        .split_once('/')
        .is_some_and(|(provider_id, model_id)| {
            crate::catalog()
                .ok()
                .is_some_and(|catalog| catalog.contains_model(provider_id, model_id))
        });
    if base_url.is_some_and(|url| !url.is_empty()) && !listed {
        return Ok(None);
    }
    let (provider_id, model_id) = model.split_once('/').ok_or_else(|| {
        format!("model '{model}' is not a catalog id: expected '<provider>/<model>'")
    })?;
    let catalog = crate::catalog().map_err(|error| error.to_string())?;
    if catalog.is_withdrawn(provider_id, model_id) {
        return Err(
            format!("catalog model '{provider_id}/{model_id}' was withdrawn upstream").into(),
        );
    }
    if family_override.is_none() && catalog.model_for_serving(provider_id, model_id).is_none() {
        return Err(format!("catalog has no served model '{model}'").into());
    }
    Ok(catalog_context_limit(
        &catalog,
        provider_id,
        model_id,
        family_override,
        variant,
        None,
    ))
}

/// The context window the catalog gives a fresh episode of `provider_id`/`model_id`. Under a
/// wire-family override, ChatGPT uses its auth method's context limit, and Code Assist uses its
/// canonical model id.
/// Otherwise the served model's limit answers, under `recorded_family` for an OpenCode Go resume.
pub(super) fn catalog_context_limit(
    catalog: &crate::runtime::CatalogSnapshot,
    provider_id: &str,
    model_id: &str,
    family_override: Option<WireFamilyId>,
    variant: Option<&str>,
    recorded_family: Option<WireFamilyId>,
) -> Option<u64> {
    if let Some(family) = family_override {
        if family == WireFamilyId::OpenAiResponsesChatgpt {
            return catalog.context_limit_for_auth_method(
                AuthMethod::Chatgpt.as_token(),
                provider_id,
                model_id,
            );
        }
        let canonical = (family == WireFamilyId::GoogleCodeAssist)
            .then(|| {
                catalog
                    .code_assist_route(provider_id, model_id, variant)
                    .ok()
            })
            .flatten()
            .map(|route| route.0);
        return catalog.context_limit(provider_id, canonical.as_deref().unwrap_or(model_id));
    }
    let serving = match recorded_family {
        Some(family) => catalog.model_for_serving_with_family(provider_id, model_id, family),
        None => catalog.model_for_serving(provider_id, model_id),
    };
    serving.and_then(|(_, model_spec)| model_spec.limits.context)
}

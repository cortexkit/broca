//! What a recorded run config says about rendering and caching, read back for a later episode.

use super::*;

fn frozen_render_config(
    config: &broca_records::record::RunConfig,
) -> Option<broca_catalog::live::FrozenRenderConfig> {
    serde_json::from_value(config.frozen_render_config.clone()).ok()
}

pub(super) fn frozen_cache_policy(
    config: &broca_records::record::RunConfig,
) -> Option<CachePolicy> {
    frozen_render_config(config).and_then(|frozen| frozen.cache)
}

pub(super) fn frozen_prompt_cache_key(config: &broca_records::record::RunConfig) -> Option<String> {
    frozen_render_config(config).and_then(|frozen| frozen.prompt_cache_key)
}

/// The cache policy and caller cache key an episode takes as frozen instead of resolving its
/// own. `Some` for a new episode (not a resume) whose request has `inherit_frozen_cache` set,
/// which a steer or interrupt that omitted `cache` gets: the values come from `last`, the
/// config of the session's latest episode. `None` otherwise, including when the session has
/// no episode yet.
pub(super) fn inherited_cache(
    req: &broca_core::RunRequest,
    fresh_episode: bool,
    last: Option<&broca_records::record::RunConfig>,
) -> Option<(Option<CachePolicy>, Option<String>)> {
    if !(req.inherit_frozen_cache && fresh_episode) {
        return None;
    }
    let config = last?;
    Some((frozen_cache_policy(config), frozen_prompt_cache_key(config)))
}

/// Decode the whole admission bundle so upstream routing changes cannot move a resumed run.
pub(super) fn decode_recorded_render_config(
    config: &broca_records::record::RunConfig,
) -> Result<broca_provider::wire::FrozenRenderConfig, String> {
    serde_json::from_value(config.frozen_render_config.clone())
        .map_err(|error| format!("recorded provider render config cannot be decoded: {error}"))
}

/// An unreadable bundle has no renderer or transport. Passing this null identity to
/// core preserves its durable, permanent frozen_render_config_unverifiable refusal.
struct UnverifiableRecordedProvider;

#[async_trait]
impl broca_core::Provider for UnverifiableRecordedProvider {
    async fn step(
        &self,
        _: broca_protocol::StepId,
        _: &broca_protocol::CallOptions,
    ) -> mpsc::Receiver<broca_protocol::NormalizedEvent> {
        let (_, rx) = mpsc::channel(1);
        rx
    }
    fn render_request(&self, _: &broca_protocol::CallOptions) -> Vec<u8> {
        Vec::new()
    }
    fn renderer_version(&self) -> u32 {
        0
    }
    fn reproduces_renderer_version(&self, _: u32) -> bool {
        false
    }
    fn render_config_blob(&self) -> serde_json::Value {
        serde_json::Value::Null
    }
}

pub(super) fn unverifiable_recorded_resolution(
    model: &str,
    method: Option<AuthMethod>,
    family_override: Option<WireFamilyId>,
) -> broca_catalog::live::ProviderResolution {
    // This family value satisfies the executor's auth-method consistency check only;
    // the null provider cannot render or send a request for any family.
    let family = family_override.unwrap_or(WireFamilyId::OpenAiChat);
    broca_catalog::live::ProviderResolution {
        provider: Box::new(UnverifiableRecordedProvider),
        auth_method: method,
        family_id: family,
        family: format!("{family:?}"),
        base_url: "<unverifiable>".into(),
        wire_model: model.into(),
        auth_desc: "no transport for an unverifiable render config".into(),
        provider_tag: model
            .split_once('/')
            .map_or("openai-compatible", |(provider, _)| provider)
            .into(),
        context_limit: None,
        trust_id: None,
    }
}

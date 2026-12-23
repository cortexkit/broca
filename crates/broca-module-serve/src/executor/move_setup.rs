use super::{
    family_for_method, AdmissionList, AuthMethod, AuthMode, LiveLoopExecutor, WireFamilyId,
    FALLBACK_METHOD,
};
use broca_catalog::live::{self, EpisodeRenderConfig, ResolveOptions};
use broca_core::{compaction_provider::notice::HistoryEditCost, compaction_v2::host};
use broca_module::store_import::MoveSetup;
use broca_protocol::request::ModelHandle;
use broca_wire::head_import::SealMoveList;

impl LiveLoopExecutor {
    /// Infers the wire family from configuration alone. A move has
    /// not admitted a send yet and must not allocate an account or look up a secret.
    pub(super) fn default_compaction_auth_method(
        &self,
        provider: &str,
        model: &str,
    ) -> Result<Option<AuthMethod>, String> {
        let method = self.model_auth_method(provider, model, None, &AdmissionList::default())?;
        Ok(self
            .vault
            .as_ref()
            .filter(|_| self.provider_base_url.is_none())
            .map(|vault| {
                broca_module_serve::auth_routing::resolve_credential_id(
                    provider,
                    method,
                    None,
                    &vault.methods,
                    FALLBACK_METHOD,
                )
                .method
            }))
    }

    pub(super) async fn resolve_move_setup(
        &self,
        request: &SealMoveList,
    ) -> Result<MoveSetup, String> {
        let model = ModelHandle {
            provider_module_id: request.model.provider.clone(),
            model_id: request.model.model.clone(),
        };
        let id = format!("{}/{}", model.provider_module_id, model.model_id);
        let auth_method =
            self.default_compaction_auth_method(&model.provider_module_id, &model.model_id)?;
        let family_override = auth_method.and_then(family_for_method);
        let options = ResolveOptions {
            auth_method,
            family_override,
            variant: request.model.variant.as_deref(),
            media: true,
            compaction_media_limits: self.provider_declares_media_limits(&request.reader).await,
            ..Default::default()
        };
        let render = EpisodeRenderConfig {
            base_url: self.provider_overrides.base_url(&model.provider_module_id),
            ..Default::default()
        };
        // No provider can call the network here. The pause-only ChatGPT constructor freezes
        // the same renderer without having to assemble account headers from a token.
        let client = self.provider_client.clone();
        let resolved = if family_override == Some(WireFamilyId::OpenAiResponsesChatgpt) {
            live::resolve_chatgpt_pause_episode_with_client(&id, None, &options, client, render)
        } else if let Some(base) = self
            .provider_base_url
            .as_deref()
            .filter(|url| !url.is_empty())
        {
            live::resolve_catalog_episode_at_base_url(
                &id,
                base,
                None,
                &AuthMode::None,
                &options,
                client,
                render,
            )
        } else {
            live::resolve_catalog_episode_with_client(
                &id,
                None,
                &AuthMode::None,
                &options,
                client,
                render,
            )
        }
        .map_err(|error| error.to_string())?;
        let config = resolved.provider.render_config_blob();
        let conditions = host::conditions_of(
            &host::Frozen {
                model: &model,
                variant: request.model.variant.as_deref(),
                service_tier: None,
                frozen_render_config: &config,
                tools: &[],
                global_system: None,
                auth_selection: None,
                context_limit: resolved.context_limit,
                max_output_tokens: None,
            },
            &[],
            resolved.provider.history_edit_cost() == Some(HistoryEditCost::FullResend),
            None,
            None,
            &|_| None,
            None,
        )?;
        Ok(MoveSetup {
            runner: self.runner_module.clone(),
            context_window: conditions.context_window,
            output_reserve: conditions.output_reserve,
            rules: conditions.rules,
        })
    }
}

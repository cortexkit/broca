use super::{
    family_for_method, AdmissionList, AuthMethod, AuthMode, LiveLoopExecutor, WireFamilyId,
    FALLBACK_METHOD,
};
use broca_catalog::live::{self, EpisodeRenderConfig, ResolveOptions};
use broca_core::{compaction_provider::notice::HistoryEditCost, compaction_v2::host};
use broca_module::move_in::SignatureForm;
use broca_module::store_import::MoveSetup;
use broca_protocol::request::ModelHandle;
use broca_provider::policy::ReasoningEchoFormat;
use broca_provider::wire::FrozenRenderConfig;
use broca_wire::head_import::SealMoveList;
use serde::Deserialize as _;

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
        self.list_is_proven().await?;
        let model = ModelHandle::new(&request.model.provider, &request.model.model);
        let variant = request.model.variant.as_deref();
        let media_limits = self.provider_declares_media_limits(&request.reader).await;
        let resolved = self.resolve_for_move(&model, variant, media_limits)?;
        let config = resolved.provider.render_config_blob();
        let conditions = host::conditions_of(
            &host::Frozen {
                model: &model,
                variant,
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

    /// How the requests of a chat that goes on with `model` send its signatures back. The family
    /// that the first send would freeze decides it, because one provider can have several.
    pub(super) fn resolve_signature_form(
        &self,
        model: &ModelHandle,
    ) -> Result<Option<SignatureForm>, String> {
        let resolved = self.resolve_for_move(model, None, false)?;
        let config = FrozenRenderConfig::deserialize(resolved.provider.render_config_blob())
            .map_err(|error| error.to_string())?;
        Ok(match config.family_id {
            // Bedrock takes back the signatures of Anthropic's models and no others.
            WireFamilyId::AnthropicMessages | WireFamilyId::BedrockConverse => {
                Some(SignatureForm::Anthropic)
            }
            WireFamilyId::Gemini => Some(SignatureForm::Gemini),
            WireFamilyId::GoogleCodeAssist => Some(SignatureForm::GoogleCodeAssist),
            WireFamilyId::OpenAiResponses => Some(SignatureForm::OpenAiResponses),
            WireFamilyId::OpenAiResponsesChatgpt => Some(SignatureForm::OpenAiResponsesChatgpt),
            WireFamilyId::OpenAiChat => config
                .reasoning_echo
                .filter(|echo| echo.format == ReasoningEchoFormat::OpenRouterDetails)
                .map(|_| SignatureForm::OpenRouter),
        })
    }

    /// What a first send with `model` would resolve to, from configuration alone.
    fn resolve_for_move(
        &self,
        model: &ModelHandle,
        variant: Option<&str>,
        compaction_media_limits: bool,
    ) -> Result<live::ProviderResolution, String> {
        let id = format!("{}/{}", model.provider_module_id, model.model_id);
        let auth_method =
            self.default_compaction_auth_method(&model.provider_module_id, &model.model_id)?;
        let family_override = auth_method.and_then(family_for_method);
        let options = ResolveOptions {
            auth_method,
            family_override,
            variant,
            media: true,
            compaction_media_limits,
            ..Default::default()
        };
        let render = EpisodeRenderConfig {
            base_url: self.provider_overrides.base_url(&model.provider_module_id),
            ..Default::default()
        };
        // No provider can call the network here. The pause-only ChatGPT constructor freezes
        // the same renderer without having to assemble account headers from a token.
        let client = self.provider_client.clone();
        if family_override == Some(WireFamilyId::OpenAiResponsesChatgpt) {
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
        .map_err(|error| error.to_string())
    }
}

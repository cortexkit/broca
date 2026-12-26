use super::{
    family_for_method, AdmissionList, AuthMethod, AuthMode, LiveLoopExecutor, RunError,
    WireFamilyId, FALLBACK_METHOD,
};
use broca_catalog::live::{self, EpisodeRenderConfig, ResolveOptions};
use broca_catalog::CatalogSnapshot;
use broca_core::{compaction_provider::notice::HistoryEditCost, compaction_v2::host};
use broca_module::executor::ModelFactsError;
use broca_module::move_in::SignatureForm;
use broca_module::store_import::MoveSetup;
use broca_module_serve::auth_routing::default_method;
use broca_protocol::request::ModelHandle;
use broca_provider::policy::ReasoningEchoFormat;
use broca_provider::wire::FrozenRenderConfig;
use broca_wire::head_import::SealMoveList;
use serde::Deserialize as _;

/// How the first send with a model would find it, known without admitting one.
pub(super) struct FirstSendModel {
    /// The provider under whose name the catalog lists the model. It is another than the one
    /// asked for when that one, such as a company's gateway, borrows a catalog provider's rows.
    pub provider: String,
    /// The sign-in method of the provider that was asked for.
    pub method: Option<AuthMethod>,
    /// The model list the two were found with. `None` only on the mock endpoint, which also
    /// serves models that no list has.
    catalog: Option<CatalogSnapshot>,
}

impl LiveLoopExecutor {
    /// Finds `model` of `account_provider` as the first send with it does. It reads only the
    /// model list and the vault's listing: no secret is read, no account is chosen and no
    /// connection opened.
    pub(super) async fn first_send_model(
        &self,
        account_provider: &str,
        model: &str,
    ) -> Result<FirstSendModel, ModelFactsError> {
        self.list_is_proven()
            .await
            .map_err(ModelFactsError::NotYet)?;
        let catalog = match broca_catalog::catalog() {
            Ok(catalog) => Some(catalog),
            Err(_) if self.provider_base_url.is_some() => None,
            Err(error) => return Err(ModelFactsError::NotYet(error.to_string())),
        };
        let served = match self
            .served_provider_for(account_provider, model, catalog.as_ref())
            .await
        {
            Ok(served) => served,
            // No key says whose rows the provider borrows, so it is looked up under its own
            // name, and the caller hears from the catalog that it has no such model.
            Err(RunError::Config(_) | RunError::ProviderNotSignedIn(_)) => None,
            Err(error) => return Err(ModelFactsError::NotYet(error.to_string())),
        };
        let (provider, method) = match served {
            // The rows are borrowed, the way to sign in isn't: a gateway's key isn't sent as the
            // catalog provider's own keys are.
            Some(served) => {
                let listing = self.cached_selection_listing();
                let method = listing
                    .and_then(|listing| default_method(&listing, account_provider))
                    .unwrap_or(FALLBACK_METHOD);
                (served, Some(method))
            }
            None => {
                let method = self
                    .default_compaction_auth_method(account_provider, model)
                    .map_err(ModelFactsError::NoSuchModel)?;
                (account_provider.to_owned(), method)
            }
        };
        Ok(FirstSendModel {
            provider,
            method,
            catalog,
        })
    }

    /// Infers the wire family from configuration alone. A move has
    /// not admitted a send yet and must not allocate an account or look up a secret.
    fn default_compaction_auth_method(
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
    ) -> Result<MoveSetup, ModelFactsError> {
        let first = self
            .first_send_model(&request.model.provider, &request.model.model)
            .await?;
        let model = ModelHandle::new(&request.model.provider, &request.model.model);
        let variant = request.model.variant.as_deref();
        let media_limits = self.provider_declares_media_limits(&request.reader).await;
        let resolved = self
            .resolve_for_move(&first, &model.model_id, variant, media_limits)
            .map_err(ModelFactsError::NoSuchModel)?;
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
        )
        .map_err(ModelFactsError::NoSuchModel)?;
        Ok(MoveSetup {
            runner: self.runner_module.clone(),
            context_window: conditions.context_window,
            output_reserve: conditions.output_reserve,
            rules: conditions.rules,
        })
    }

    /// How the requests of a chat that goes on with `model` send its signatures back. The family
    /// that the first send would freeze decides it, because one provider can have several.
    pub(super) async fn resolve_signature_form(
        &self,
        model: &ModelHandle,
    ) -> Result<Option<SignatureForm>, ModelFactsError> {
        let first = self
            .first_send_model(&model.provider_module_id, &model.model_id)
            .await?;
        let resolved = self
            .resolve_for_move(&first, &model.model_id, None, false)
            .map_err(ModelFactsError::NoSuchModel)?;
        let config = FrozenRenderConfig::deserialize(resolved.provider.render_config_blob())
            .map_err(|error| ModelFactsError::NoSuchModel(error.to_string()))?;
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

    /// What the first send that `first` describes would resolve to, from configuration alone.
    fn resolve_for_move(
        &self,
        first: &FirstSendModel,
        model: &str,
        variant: Option<&str>,
        compaction_media_limits: bool,
    ) -> Result<live::ProviderResolution, String> {
        let id = format!("{}/{model}", first.provider);
        let family_override = first.method.and_then(family_for_method);
        let options = ResolveOptions {
            catalog: first.catalog.as_ref(),
            auth_method: first.method,
            family_override,
            variant,
            media: true,
            compaction_media_limits,
            ..Default::default()
        };
        let render = EpisodeRenderConfig {
            base_url: self.provider_overrides.base_url(&first.provider),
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

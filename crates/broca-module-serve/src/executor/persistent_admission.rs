//! Resolving a fresh episode's provider when its send asks for a reasoning mode.
//!
//! The catalog checks the mode against the served model and its route, and on an OpenAI API
//! key freezes it at once. A ChatGPT sign-in needs one more input first: the persistent texts
//! its models endpoint serves, only to that sign-in. So a ChatGPT episode is resolved once
//! without them, its provider reads them with the run's own credential and address, and the
//! episode is resolved again with the texts frozen in. A refusal at any point writes nothing.

use std::collections::HashSet;
use std::sync::Mutex;

use broca_catalog::live::{
    EpisodeRenderConfig, ProviderResolution, ReasoningModeAdmission, ResolutionError,
    ResolveOptions, TierAdmission, WireFamilyId,
};
use broca_core::provider::ModelsReadFailure;
use broca_core::run::{CatalogWithdrawn, ReasoningModeRefusal, ReasoningModeRefusalKind, RunError};
use broca_module_serve::catalog_trust::FrozenListId;
use broca_protocol::ProviderError;
use broca_provider::persistent_reasoning as persistent;
use broca_provider::ProviderHttpClient;
use cortexkit_role_llm_runner::errors::{causes, CATALOG_WITHDRAWN};

use super::AuthResolution;

/// The fresh-episode resolution `admit_episode` asks for. `pause_only` resolves a ChatGPT
/// episode whose routing hasn't admitted it yet, with no credential. `tools_disabled` is a send
/// that asks for no tools (`RunControl::send_disabled_tools`; a plan offering none doesn't), which
/// persistent mode refuses once the model and route are known to take it, in the contract's
/// order (`SendRequest::check_reasoning_mode`): on a ChatGPT sign-in that is only after its
/// models endpoint said the model takes it. A send without a reasoning mode resolves exactly as
/// before.
///
/// `run_client` gives the client for requests judged by one model list, and `recorded_list` is the
/// trust id of a resumed run's list. Each resolution gets a client of its own, so the read of
/// ChatGPT's models is judged by the list this admission is resolving, before anything is frozen.
#[allow(clippy::too_many_arguments)]
pub(super) async fn resolve(
    model_id: &str,
    provider_base_url: Option<&str>,
    max_output: Option<u32>,
    resolution: &AuthResolution,
    options: &ResolveOptions<'_>,
    run_client: impl Fn(FrozenListId) -> ProviderHttpClient,
    recorded_list: Option<Option<&str>>,
    render: EpisodeRenderConfig<'_>,
    (pause_only, tools_disabled): (bool, bool),
    tier: Option<&TierAdmission<'_>>,
) -> Result<ProviderResolution, RunError> {
    let resolve = |options: &ResolveOptions<'_>| {
        let list = FrozenListId::default();
        let client = run_client(list.clone());
        let resolved = if pause_only && tier.is_none() {
            broca_catalog::live::resolve_chatgpt_pause_episode_with_client(
                model_id, max_output, options, client, render,
            )
        } else if let Some(tier) = tier {
            broca_catalog::live::resolve_catalog_episode_for_tier(
                model_id,
                max_output,
                &resolution.mode,
                options,
                client,
                render,
                TierAdmission {
                    route: tier.route,
                    approved: tier.approved,
                    base_url: tier.base_url,
                    chatgpt_pause_only: tier.chatgpt_pause_only,
                },
            )
        } else {
            super::resolve_provider_for_episode(
                model_id,
                provider_base_url,
                max_output,
                resolution,
                options,
                client,
                render,
            )
        }?;
        // A resumed run's settings still come from the list its start froze them from, whatever
        // list is installed now.
        list.fill(recorded_list.unwrap_or(resolved.trust_id.as_deref()));
        Ok::<_, ResolutionError>(resolved)
    };
    let first = resolve(options)?;
    let Some(requested) = options.reasoning_mode else {
        return Ok(first);
    };
    if first.family_id != WireFamilyId::OpenAiResponsesChatgpt {
        // The catalog took the mode for this model and route; only now does a send asking for
        // no tools count against it.
        check_tools(model_id, requested.mode, tools_disabled)
            .map_err(RunError::ReasoningModeRefused)?;
        return Ok(first);
    }
    // A sign-in that needs repairing, or one routing hasn't admitted, holds no credential to
    // read the models with.
    let credential = resolution
        .selection
        .as_ref()
        .filter(|_| !pause_only && resolution.pause.is_none())
        .map(|selection| {
            selection
                .resolved_credential_id
                .as_deref()
                .unwrap_or(&selection.credential_id)
        });
    let chatgpt = chatgpt_mode(model_id, &requested, &first, credential, tools_disabled).await?;
    let mut options = options.clone();
    options.reasoning_mode = Some(ReasoningModeAdmission {
        mode: requested.mode,
        chatgpt: Some(&chatgpt),
    });
    Ok(resolve(&options)?)
}

/// The reasoning mode a run's admission asks the catalog for: the send's, on a fresh episode
/// only. A resumed run renders the mode its recorded config froze (see [`check_resumed`]).
pub(super) fn requested(
    req: &broca_core::RunRequest,
    fresh_episode: bool,
) -> Option<ReasoningModeAdmission<'_>> {
    req.reasoning_mode
        .as_ref()
        .filter(|_| fresh_episode)
        .map(|mode| ReasoningModeAdmission {
            mode,
            chatgpt: None,
        })
}

/// Refuses a resumed run whose request names a reasoning mode its recorded config doesn't
/// hold, rather than resume it without the mode. A run is resumed under the request it was
/// admitted with, whose mode admission froze, so this guards a damaged or foreign record only.
pub(super) fn check_resumed(
    req: &broca_core::RunRequest,
    fresh_episode: bool,
    recorded: Option<&broca_provider::wire::FrozenRenderConfig>,
) -> Result<(), ReasoningModeRefusal> {
    match (&req.reasoning_mode, recorded) {
        (Some(mode), Some(frozen)) if !fresh_episode && persistent::mode(frozen).is_none() => {
            Err(ReasoningModeRefusal::unsupported(
                format!("{}/{}", req.model.provider_module_id, req.model.model_id),
                mode,
                format!(
                    "the run being resumed was admitted without reasoning_mode \"{}\"",
                    mode.as_str()
                ),
            ))
        }
        _ => Ok(()),
    }
}

/// Refuses `mode`, which the served model and route take, when the send asks for no tools: the
/// contract's own check, with the effort conflict already refused by the serve layer.
fn check_tools(
    model_id: &str,
    mode: &broca_protocol::reasoning_mode::ReasoningMode,
    tools_disabled: bool,
) -> Result<(), ReasoningModeRefusal> {
    cortexkit_role_llm_runner::send::SendRequest::new("", "")
        .with_reasoning_mode(mode.clone())
        .check_reasoning_mode(false, true, true, tools_disabled)
        .map_err(|problem| {
            ReasoningModeRefusal::problem(
                model_id,
                problem,
                broca_protocol::reasoning_mode::tools_disabled_message(mode),
            )
        })
}

/// The refusal of an admission whose read of ChatGPT's models was held back with `error`, because
/// the model list it is resolving may not be used.
fn withheld(error: ProviderError) -> RunError {
    let replaced = error.cause.as_deref() == Some(causes::MODEL_LIST_REPLACED);
    // A list replaced while a run was being admitted is no reason to call it withdrawn: the
    // same message works under the new list. A new send never sees this answer, because it is
    // decided again under that list. The contract keeps that cause for work that can't change
    // lists, such as a run that already started.
    if error.provider_code.as_deref() == Some(CATALOG_WITHDRAWN) && !replaced {
        return RunError::CatalogWithdrawn(CatalogWithdrawn { cause: error.cause });
    }
    RunError::Transient(error.message)
}

/// What a ChatGPT episode freezes for its persistent mode: the texts its sign-in's models
/// endpoint serves for the model, with the budget starting now. `credential` is the sign-in's
/// resolved credential id, `None` when the episode holds no usable sign-in yet, which can't read
/// them. A send asking for no tools is refused only once the endpoint said the model takes the
/// mode, as the contract orders the refusals.
async fn chatgpt_mode(
    model_id: &str,
    requested: &ReasoningModeAdmission<'_>,
    first: &ProviderResolution,
    credential: Option<&str>,
    tools_disabled: bool,
) -> Result<persistent::ChatgptPersistent, RunError> {
    let transient = |reason: String, retry_after_secs| {
        RunError::ReasoningModeRefused(ReasoningModeRefusal {
            model: model_id.to_owned(),
            reason,
            kind: ReasoningModeRefusalKind::Transient { retry_after_secs },
        })
    };
    // A sign-in that is missing or paused refuses the send as a passing failure, queued or not:
    // the send ends, and later sends go on.
    let Some(credential) = credential else {
        return Err(transient(
            "reasoning_mode \"persistent\" on a ChatGPT sign-in reads the sign-in's models \
             first, and this send has no usable ChatGPT sign-in yet; sign in and send again"
                .into(),
            None,
        ));
    };
    let models = match first.provider.read_chatgpt_models(credential).await {
        Some(Ok(models)) => models,
        // The endpoint wasn't asked, because the model list may not be used. That says nothing
        // about the mode or the sign-in, so the refusal isn't one of the mode.
        Some(Err(ModelsReadFailure {
            withheld: Some(error),
            ..
        })) => return Err(withheld(*error)),
        Some(Err(failure)) => {
            tracing::warn!(
                model = model_id,
                error = %failure.message,
                "persistent reasoning: the ChatGPT models endpoint can't be read"
            );
            // A rejected sign-in (401 or 403) gets no earlier answer: the read already dropped
            // the answer it had cached for the credential.
            return Err(transient(
                format!(
                    "reasoning_mode \"persistent\" needs the texts ChatGPT's models endpoint \
                     serves, and it can't be read now: {}",
                    failure.message
                ),
                failure.retry_after_secs,
            ));
        }
        None => {
            return Err(RunError::ReasoningModeRefused(
                ReasoningModeRefusal::unsupported(
                    model_id,
                    requested.mode,
                    format!(
                        "model '{model_id}' resolved to a provider that can't read ChatGPT's models"
                    ),
                ),
            ))
        }
    };
    let texts = persistent::served_persistent_texts(&models, &first.wire_model).map_err(|reason| {
        RunError::ReasoningModeRefused(ReasoningModeRefusal::unsupported(
            model_id,
            requested.mode,
            format!("model '{model_id}' cannot run reasoning_mode \"persistent\" on this ChatGPT sign-in: {reason}"),
        ))
    })?;
    check_tools(model_id, requested.mode, tools_disabled)
        .map_err(RunError::ReasoningModeRefused)?;
    if texts.vendored_instructions {
        log_vendored_once(&first.wire_model);
    }
    let start_ms = broca_core::run::epoch_millis().unwrap_or_default();
    Ok(texts.freeze(start_ms))
}

/// Logs, once per model in this process, that ChatGPT's models endpoint served no persistent
/// instructions, so the run uses Codex's built-in text.
fn log_vendored_once(slug: &str) {
    static LOGGED: Mutex<Option<HashSet<String>>> = Mutex::new(None);
    let mut logged = LOGGED.lock().unwrap_or_else(|error| error.into_inner());
    if logged
        .get_or_insert_with(HashSet::new)
        .insert(slug.to_owned())
    {
        tracing::info!(
            model = slug,
            "persistent reasoning: ChatGPT's models endpoint serves no persistent instructions \
             for this model; using Codex's built-in text"
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use broca_protocol::error::ErrorClass;
    use broca_protocol::reasoning_mode::ReasoningMode;
    use serde_json::json;

    /// A provider whose models endpoint answers with `answer`.
    struct Models(Option<Result<serde_json::Value, broca_core::provider::ModelsReadFailure>>);

    #[async_trait::async_trait]
    impl broca_core::provider::Provider for Models {
        async fn step(
            &self,
            _step_id: broca_protocol::StepId,
            _opts: &broca_protocol::request::CallOptions,
        ) -> tokio::sync::mpsc::Receiver<broca_protocol::NormalizedEvent> {
            tokio::sync::mpsc::channel(1).1
        }

        async fn read_chatgpt_models(
            &self,
            credential: &str,
        ) -> Option<Result<serde_json::Value, broca_core::provider::ModelsReadFailure>> {
            assert_eq!(
                credential, "chatgpt:openai/sign-in",
                "read with the resolved credential"
            );
            self.0.clone()
        }
    }

    fn resolved(
        answer: Option<Result<serde_json::Value, broca_core::provider::ModelsReadFailure>>,
    ) -> ProviderResolution {
        ProviderResolution {
            provider: Box::new(Models(answer)),
            auth_method: None,
            family_id: WireFamilyId::OpenAiResponsesChatgpt,
            family: "OpenAiResponsesChatgpt".into(),
            base_url: "https://chatgpt.invalid/backend-api/codex".into(),
            wire_model: "gpt-6.3-astra".into(),
            auth_desc: "test".into(),
            provider_tag: "openai".into(),
            context_limit: None,
            trust_id: None,
        }
    }

    async fn mode_for(
        answer: Option<Result<serde_json::Value, broca_core::provider::ModelsReadFailure>>,
        signed_out: bool,
    ) -> Result<persistent::ChatgptPersistent, ReasoningModeRefusal> {
        mode_with(answer, signed_out, false).await
    }

    async fn mode_with(
        answer: Option<Result<serde_json::Value, broca_core::provider::ModelsReadFailure>>,
        signed_out: bool,
        tools_disabled: bool,
    ) -> Result<persistent::ChatgptPersistent, ReasoningModeRefusal> {
        let requested = ReasoningModeAdmission {
            mode: &ReasoningMode::Persistent,
            chatgpt: None,
        };
        chatgpt_mode(
            "openai/gpt-6.3-astra",
            &requested,
            &resolved(answer),
            (!signed_out).then_some("chatgpt:openai/sign-in"),
            tools_disabled,
        )
        .await
        .map_err(|error| match error {
            RunError::ReasoningModeRefused(refusal) => refusal,
            other => panic!("expected a reasoning-mode refusal, got {other:?}"),
        })
    }

    /// On a ChatGPT sign-in the models endpoint decides whether the model takes the mode, so a
    /// send asking for no tools is refused for that only once it does: an answer without a
    /// budget, or without the model, is `reasoning_mode_unsupported` first.
    #[tokio::test]
    async fn a_chatgpt_send_with_no_tools_meets_unsupported_first() {
        use broca_protocol::reasoning_mode::ReasoningModeProblem;
        let problem = |refused: ReasoningModeRefusal| match refused.kind {
            ReasoningModeRefusalKind::Problem(problem) => problem,
            other => panic!("expected the contract's refusal, got {other:?}"),
        };
        for models in [
            json!({"models": [{"slug": "gpt-6.3-astra", "model_messages": {}}]}),
            json!({"models": []}),
        ] {
            let refused = mode_with(Some(Ok(models)), false, true).await.unwrap_err();
            assert_eq!(
                problem(refused),
                ReasoningModeProblem::Unsupported(ReasoningMode::Persistent)
            );
        }
        let takes = json!({"models": [{"slug": "gpt-6.3-astra",
            "model_messages": {"persistent_turn_budget": budget()}}]});
        let refused = mode_with(Some(Ok(takes)), false, true).await.unwrap_err();
        assert_eq!(problem(refused), ReasoningModeProblem::ToolsDisabled);
    }

    /// A sign-in the endpoint rejects, or none at all, refuses the send as `transient`, the same
    /// refusal a queued send ends with; it never waits in the queue and never gets an earlier
    /// answer.
    #[tokio::test]
    async fn a_rejected_or_missing_sign_in_refuses_transient() {
        let rejected = broca_core::provider::ModelsReadFailure {
            message: "the ChatGPT models endpoint answered 401 Unauthorized".into(),
            retry_after_secs: None,
            auth_rejected: true,
            withheld: None,
        };
        let transient = ReasoningModeRefusalKind::Transient {
            retry_after_secs: None,
        };
        let refused = mode_for(Some(Err(rejected)), false).await.unwrap_err();
        assert_eq!(refused.kind, transient);
        let signed_out = mode_for(Some(Ok(json!({}))), true).await.unwrap_err();
        assert_eq!(signed_out.kind, transient);
    }

    /// A read held back because the model list may not be used refuses the send for that reason,
    /// with its cause. A list that was only replaced refuses it with a plain `transient`: the
    /// same send works under the new list.
    #[tokio::test]
    async fn a_read_held_back_for_the_model_list_refuses_with_the_lists_reason() {
        let mode = ReasoningMode::Persistent;
        let requested = ReasoningModeAdmission {
            mode: &mode,
            chatgpt: None,
        };
        for (cause, withdrawn) in [
            (None, true),
            (Some(causes::TRUST_RECORD_UNREADABLE), true),
            (Some(causes::MODEL_LIST_REPLACED), false),
        ] {
            let error: ProviderError = serde_json::from_value(json!({
                "class": "transient",
                "message": "not sent",
                "provider_code": CATALOG_WITHDRAWN,
                "cause": cause,
            }))
            .unwrap();
            let held_back = ModelsReadFailure {
                message: "not sent".into(),
                retry_after_secs: None,
                auth_rejected: false,
                withheld: Some(Box::new(error)),
            };
            let first = resolved(Some(Err(held_back)));
            let credential = Some("chatgpt:openai/sign-in");
            let refused = chatgpt_mode("openai/m", &requested, &first, credential, false).await;
            match refused.unwrap_err() {
                RunError::CatalogWithdrawn(refusal) => {
                    assert!(withdrawn, "{cause:?}");
                    assert_eq!(refusal.cause.as_deref(), cause);
                }
                RunError::Transient(message) => {
                    assert!(!withdrawn, "{cause:?}");
                    assert_eq!(message, "not sent");
                }
                other => panic!("{other:?}"),
            }
        }
    }

    /// A resumed run keeps the mode its recorded config froze, and one whose record lost it is
    /// refused rather than resumed without it; a fresh episode is never checked here.
    #[test]
    fn a_resumed_run_never_silently_loses_its_mode() {
        let mut req: broca_core::RunRequest = broca_core::RunRequest::from_submission(
            serde_json::from_value(json!({
                "model": {"provider_module_id": "openai", "model_id": "gpt-6.3-astra"},
                "input": [{"role": "user", "content": [{"type": "text", "text": "go"}]}],
            }))
            .unwrap(),
            broca_protocol::RunId("r".into()),
            broca_protocol::BindIdentity::new("/p", "h", "s"),
            broca_protocol::SubmissionId(String::new()),
        );
        req.reasoning_mode = Some(ReasoningMode::Persistent);
        let plain = broca_provider::families::openai_responses_frozen_config("gpt-6.3-astra");
        let mut frozen = plain.clone();
        assert!(persistent::freeze(
            &mut frozen,
            persistent::PersistentReasoning::Api {
                deadline: persistent::API_DEADLINE.into()
            }
        ));
        assert_eq!(check_resumed(&req, false, Some(&frozen)), Ok(()));
        let refused = check_resumed(&req, false, Some(&plain)).unwrap_err();
        assert_eq!(refused.class(), ErrorClass::Permanent);
        assert_eq!(check_resumed(&req, true, Some(&plain)), Ok(()));
        assert!(requested(&req, false).is_none());
        assert!(requested(&req, true).is_some());
    }

    fn budget() -> serde_json::Value {
        json!({"instructions": "Check the clock.", "deadline_template": "By {{ deadline }}.",
               "budget_seconds": 86400, "refresh_interval_seconds": 43200})
    }

    /// A send naming the mode meets the contract's refusals in its order: a model or mode the
    /// runner can't run is `reasoning_mode_unsupported` even when the run is left no tools; only
    /// a model that takes the mode is refused for having no tools (`invalid_params`).
    #[test]
    fn unsupported_comes_before_no_tools() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        use broca_catalog::live::{AuthMode, EpisodeRenderConfig, ResolveOptions};
        use broca_protocol::reasoning_mode::ReasoningModeProblem;
        let _gate = broca_catalog::runtime::test_catalog_lock()
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let row = |fact: Option<bool>| {
            let mut row = json!({
                "existence": "present",
                "model.kind": "chat",
                "capability.reasoning": true,
                "wire.npm": {"value": "@ai-sdk/openai", "from": "fixture"},
                "wire.api": {"value": "https://provider.invalid/v1", "from": "fixture"},
            });
            if let Some(fact) = fact {
                row["capability.persistent_reasoning"] = json!(fact);
            }
            row
        };
        let response = serde_json::from_value(json!({
            "source": "models.dev", "resolved_at_ms": 100, "catalog_version": 100,
            "models": {"openai/gpt-astra": row(Some(true)), "openai/gpt-plain": row(None)},
            "withheld": [], "uncertain": [],
        }))
        .unwrap();
        let cache = std::sync::Arc::new(broca_catalog::CatalogCache::empty());
        cache
            .install_for_test(response, broca_catalog::CatalogSource::Fusiform)
            .unwrap();
        broca_catalog::install_global_catalog_cache(cache);
        let auth = AuthResolution {
            credential_hosts: Default::default(),
            mode: AuthMode::Secret("test-api-key".into()),
            pause: None,
            selection: None,
            method: None,
            project_id: None,
            account_id: None,
            record_version: None,
            in_run_refresh: None,
        };
        let admit = |model: &'static str, mode: ReasoningMode, tools_disabled: bool| {
            let auth = &auth;
            async move {
                let options = ResolveOptions {
                    reasoning_mode: Some(ReasoningModeAdmission {
                        mode: &mode,
                        chatgpt: None,
                    }),
                    ..Default::default()
                };
                resolve(
                    model,
                    None,
                    Some(2048),
                    auth,
                    &options,
                    |_| broca_provider::build_provider_http_client(),
                    None,
                    EpisodeRenderConfig::default(),
                    (false, tools_disabled),
                    None,
                )
                .await
            }
        };
        let problem = |result: Result<ProviderResolution, RunError>| match result {
            Err(RunError::ReasoningModeRefused(ReasoningModeRefusal {
                kind: ReasoningModeRefusalKind::Problem(problem),
                ..
            })) => problem,
            other => panic!(
                "expected a reasoning-mode refusal, got {:?}",
                other.map(|_| ())
            ),
        };
        let unknown = ReasoningMode::Other("future-mode".into());
        for (model, mode, expected) in [
            (
                "openai/gpt-plain",
                ReasoningMode::Persistent,
                ReasoningModeProblem::Unsupported(ReasoningMode::Persistent),
            ),
            (
                "openai/gpt-astra",
                unknown.clone(),
                ReasoningModeProblem::Unsupported(unknown.clone()),
            ),
            (
                "openai/gpt-astra",
                ReasoningMode::Persistent,
                ReasoningModeProblem::ToolsDisabled,
            ),
        ] {
            let refused = problem(runtime.block_on(admit(model, mode, true)));
            assert_eq!(refused, expected, "{model}");
        }
        assert_eq!(
            ReasoningModeProblem::ToolsDisabled.code(),
            "invalid_params",
            "a run left no tools is the contract's invalid_params"
        );
        let admitted = runtime
            .block_on(admit("openai/gpt-astra", ReasoningMode::Persistent, false))
            .unwrap();
        assert_eq!(
            admitted.provider.render_config_blob()["persistent_reasoning"],
            json!({"route": "api", "deadline": "24h"})
        );
    }

    /// The endpoint's texts are frozen with the budget starting now.
    #[tokio::test]
    async fn served_texts_are_frozen_with_the_budget_starting_now() {
        let models = json!({"models": [{"slug": "gpt-6.3-astra", "model_messages": {
            "persistent_instructions": "Keep going.", "persistent_turn_budget": budget()}}]});
        let before = broca_core::run::epoch_millis().unwrap();
        let mode = mode_for(Some(Ok(models)), false).await.unwrap();
        assert_eq!(mode.instructions, "Keep going.");
        assert_eq!(mode.turn_budget.budget_seconds, 86_400);
        assert!(mode.budget_start_ms >= before);
    }

    /// An endpoint that can't be read refuses the send as transient, passing on how long a 429
    /// asked callers to wait; a send with no usable sign-in is refused the same way.
    #[tokio::test]
    async fn an_unreadable_endpoint_is_a_transient_refusal() {
        let failure = broca_core::provider::ModelsReadFailure {
            message: "the ChatGPT models endpoint answered 429 Too Many Requests".into(),
            retry_after_secs: Some(30),
            auth_rejected: false,
            withheld: None,
        };
        let refused = mode_for(Some(Err(failure)), false).await.unwrap_err();
        assert_eq!(
            refused.kind,
            ReasoningModeRefusalKind::Transient {
                retry_after_secs: Some(30)
            }
        );
        assert!(
            refused.reason.contains("models endpoint"),
            "{}",
            refused.reason
        );
        let signed_out = mode_for(Some(Ok(json!({}))), true).await.unwrap_err();
        assert_eq!(signed_out.class(), ErrorClass::Transient);
        assert!(
            signed_out.reason.contains("sign in"),
            "{}",
            signed_out.reason
        );
    }

    /// An answer without instructions takes Codex's built-in text; an answer without a budget,
    /// or not listing the model, refuses the mode permanently.
    #[tokio::test]
    async fn missing_texts_fall_back_or_refuse_by_what_is_missing() {
        let no_instructions = json!({"models": [{"slug": "gpt-6.3-astra",
            "model_messages": {"persistent_turn_budget": budget()}}]});
        let mode = mode_for(Some(Ok(no_instructions)), false).await.unwrap();
        assert_eq!(
            mode.instructions,
            persistent::resolve_instructions(
                persistent::CODEX_PERSISTENT_INSTRUCTIONS,
                persistent::ASYNC_MESSAGE_TOOL
            )
        );
        for (models, says) in [
            (
                json!({"models": [{"slug": "gpt-6.3-astra", "model_messages": {}}]}),
                "persistent_turn_budget",
            ),
            (
                json!({"models": [{"slug": "gpt-6.3-astra", "model_messages": {
                "persistent_cost_budget": {
                    "initial_budget": 100_000, "cost_per_second": 0.5,
                    "cost_per_prefill_token": 0.1, "cost_per_decode_token": 0.2,
                }}}]}),
                "Model Runner can't keep a cost budget yet",
            ),
            (json!({"models": []}), "does not list gpt-6.3-astra"),
        ] {
            let refused = mode_for(Some(Ok(models)), false).await.unwrap_err();
            assert_eq!(refused.class(), ErrorClass::Permanent);
            assert!(refused.reason.contains(says), "{}", refused.reason);
        }
    }
}

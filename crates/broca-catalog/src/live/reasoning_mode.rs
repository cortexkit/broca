//! A fresh episode's reasoning mode (`session.send`'s `reasoning_mode`): checked against the
//! catalog and the route, then frozen into the episode's render config.

use super::{FrozenRenderConfig, ResolutionError, ResolveOptions, WireFamilyId};

/// What a fresh episode asking for a reasoning mode brings to its resolution.
#[derive(Debug, Clone, Copy)]
pub struct ReasoningModeAdmission<'a> {
    pub mode: &'a broca_protocol::reasoning_mode::ReasoningMode,
    /// On a ChatGPT sign-in, the persistent texts its models endpoint served, as the run
    /// freezes them. ChatGPT serves them only to the signed-in account, so they are read with
    /// the resolved provider (`Provider::read_chatgpt_models`): a first resolution without them
    /// checks the catalog and the route and freezes nothing, and the episode is resolved again
    /// with them. Ignored on every other route.
    pub chatgpt: Option<&'a broca_provider::persistent_reasoning::ChatgptPersistent>,
}

/// Refuses a fresh episode naming a reasoning mode beside a variant: the contract's first
/// reasoning-mode refusal (`invalid_params` on `reasoning_mode`), checked where resolution
/// starts so no other refusal of the variant (such as `variant_unsupported`) comes first.
pub(super) fn refuse_effort(model: &str, opts: &ResolveOptions<'_>) -> Result<(), ResolutionError> {
    let (Some(requested), Some(variant)) = (opts.reasoning_mode, opts.variant) else {
        return Ok(());
    };
    Err(ResolutionError::ReasoningModeRefused(
        broca_core::run::ReasoningModeRefusal::problem(
            model,
            broca_protocol::reasoning_mode::ReasoningModeProblem::WithEffort,
            format!(
                "reasoning_mode \"{}\" replaces the reasoning effort, so the run can't also use \
                 variant '{variant}'",
                requested.mode.as_str()
            ),
        ),
    ))
}

/// Refuses a reasoning mode on a model reached through an endpoint override: with no catalog
/// row, nothing states that the model takes one.
pub(super) fn refuse_without_catalog(
    model: &str,
    opts: &ResolveOptions<'_>,
) -> Result<(), ResolutionError> {
    let Some(requested) = opts.reasoning_mode else {
        return Ok(());
    };
    Err(ResolutionError::ReasoningModeRefused(
        broca_core::run::ReasoningModeRefusal::unsupported(
            model,
            requested.mode,
            format!(
                "model '{model}' is reached through an endpoint override with no catalog row, so \
                 nothing states it takes reasoning_mode \"{}\"",
                requested.mode.as_str()
            ),
        ),
    ))
}

/// Freeze the reasoning mode a fresh episode asks for, or refuse it in the contract's order: a
/// `variant` beside the mode first (`invalid_params`), then (`reasoning_mode_unsupported`) a
/// mode this build doesn't know, a model the catalog doesn't state
/// `capability.persistent_reasoning: true` for (`fact`, absent counting as unknown), or a route
/// other than OpenAI's Responses API (an API key) or ChatGPT's (a sign-in). A ChatGPT episode is
/// frozen only once its persistent texts are known (see [`ReasoningModeAdmission::chatgpt`]).
pub(super) fn apply_reasoning_mode(
    frozen: &mut FrozenRenderConfig,
    requested: Option<ReasoningModeAdmission<'_>>,
    model: &str,
    fact: Option<bool>,
    variant: Option<&str>,
) -> Result<(), ResolutionError> {
    use broca_protocol::reasoning_mode::{ReasoningMode, ReasoningModeProblem};
    use broca_provider::persistent_reasoning as persistent;
    let Some(requested) = requested else {
        return Ok(());
    };
    let mode_name = requested.mode.as_str();
    // The serve layer refuses a send naming both; this keeps a request that reached admission
    // another way (a queued send recorded by another build) from freezing an effort beside the
    // mode.
    if let Some(variant) = variant {
        return Err(ResolutionError::ReasoningModeRefused(
            broca_core::run::ReasoningModeRefusal::problem(
                model,
                ReasoningModeProblem::WithEffort,
                format!(
                    "reasoning_mode \"{mode_name}\" replaces the reasoning effort, so the run \
                     can't also use variant '{variant}'"
                ),
            ),
        ));
    }
    let refuse =
        |reason: String| {
            ResolutionError::ReasoningModeRefused(
                broca_core::run::ReasoningModeRefusal::unsupported(model, requested.mode, reason),
            )
        };
    if *requested.mode != ReasoningMode::Persistent {
        return Err(refuse(format!(
            "reasoning_mode \"{mode_name}\" is not a mode this runner knows; it serves \
             \"persistent\""
        )));
    }
    if fact != Some(true) {
        let stated = match fact {
            Some(_) => "states capability.persistent_reasoning: false",
            None => "does not state capability.persistent_reasoning",
        };
        return Err(refuse(format!(
            "model '{model}' cannot run reasoning_mode \"persistent\": the catalog {stated} for it"
        )));
    }
    let mode = match frozen.family_id {
        WireFamilyId::OpenAiResponses => persistent::PersistentReasoning::Api {
            deadline: persistent::API_DEADLINE.into(),
        },
        WireFamilyId::OpenAiResponsesChatgpt => match requested.chatgpt {
            Some(chatgpt) => persistent::PersistentReasoning::Chatgpt(chatgpt.clone()),
            None => return Ok(()),
        },
        family => {
            return Err(refuse(format!(
                "model '{model}' is served on the {family:?} route, which cannot carry \
                 reasoning_mode \"persistent\"; it runs on an OpenAI API key or a ChatGPT sign-in"
            )))
        }
    };
    if persistent::freeze(frozen, mode) {
        Ok(())
    } else {
        Err(refuse(format!(
            "model '{model}' on the {:?} route cannot run reasoning_mode \"persistent\"",
            frozen.family_id
        )))
    }
}

//! A change of reasoning effort between two runs on the same model, and the prompt cache
//! (llm-runner §9.3.6).
//!
//! The model catalog says, per model, whether an effort change keeps the provider's cached
//! prefix (`capability.effort_change_cache`), and admission freezes that into the run
//! ([`FrozenRenderConfig::effort_change_cache`]). When it does, the run rides nothing for the
//! change and its renderer sends the change in the provider's cache-keeping form, leaving the
//! earlier bytes alone:
//!  - Anthropic Messages: a per-message effort, an empty `system` message carrying
//!    `output_config.effort` after the run's first user message, with the top-level effort left
//!    as it was ([`anthropic_plan`]).
//!  - OpenAI Responses, on the platform API and the ChatGPT backend: an input configuration
//!    update (see `openai_responses_chatgpt::effort_plan`).
//!
//! The catalog's word decides the ride, not the renderer: a request that can't carry the form
//! for one run (Anthropic thinking that isn't adaptive, which refuses a per-message change) is a
//! defect of that request path, not a reason to ride.

use std::collections::hash_map::{Entry, HashMap};
use std::rc::Rc;
use std::sync::Arc;

use broca_protocol::request::{CallOptions, EpisodeRenderInput};
use serde::Deserialize as _;
use serde_json::Value;

use crate::families::anthropic_messages::follows_catalog_facts;
use crate::policy::{ReasoningPolicy, SystemPromptPolicy};
use crate::spec::WireFamilyId;
use crate::variant::{FrozenVariant, VariantRequest};
use crate::wire::FrozenRenderConfig;

/// The beta an api-key Anthropic request needs for a per-message `output_config`. A Claude Code
/// persona request sends `per-turn-control` for the same purpose instead.
pub(crate) const PER_MESSAGE_EFFORT_BETA: &str = "mid-conversation-output-config-2026-07-01";

/// Whether an effort change from the run before keeps the cached prefix for the run `frozen`
/// renders, which is what the catalog said of its model when the run started. A run that answers
/// `false` rides `effort_change` for the change and sends it as a change of the request's own
/// effort.
pub fn keeps_cache(frozen: &FrozenRenderConfig) -> bool {
    frozen.effort_change_cache
}

/// Whether an Anthropic run sends its effort change as a per-message `output_config`. Anthropic
/// takes one only while the request thinks adaptively (Sonnet 5.5 under `between_tools` and
/// Haiku 5.5 with thinking disabled answer 400), and only with its beta, which every request of
/// such a run names: `per-turn-control` for a Claude Code persona, [`PER_MESSAGE_EFFORT_BETA`]
/// with an api key.
///
/// The catalog alone decides for a run frozen at
/// [`ANTHROPIC_CATALOG_FACTS_RENDERER_VERSION`](crate::families::ANTHROPIC_CATALOG_FACTS_RENDERER_VERSION).
/// An earlier run also asks for the persona and for a model on the persona's own list, because
/// that is how its requests were sent. The history a request is rendered from holds each earlier
/// run's shared config without its persona, so on a Claude sign-in those runs answer `false`.
pub(crate) fn per_message_effort(frozen: &FrozenRenderConfig) -> bool {
    let adaptive = matches!(
        &frozen.variant,
        Some(FrozenVariant {
            request: VariantRequest::Anthropic { thinking: Some(thinking), .. },
            ..
        }) if thinking["type"] == "adaptive"
    );
    let beta = match frozen.system_prompt {
        _ if follows_catalog_facts(frozen) => true,
        SystemPromptPolicy::RequiredIdentityLead { .. } => {
            frozen.claude_code_persona.is_some()
                && crate::claude_code_persona::sends_per_turn_control(&frozen.wire_model_id)
        }
        _ => true,
    };
    keeps_cache(frozen) && adaptive && beta
}

/// The thinking an Anthropic Messages request sends, apart from its effort: a reasoning
/// variant's own `thinking` object (none when the variant sends none), else the interleaved
/// thinking budget of the reasoning policy. Any change of it loses the cache, so it always rides.
/// Other families have no thinking mode apart from their effort and answer `None`.
pub fn thinking_mode(frozen: &FrozenRenderConfig) -> Option<String> {
    if frozen.family_id != WireFamilyId::AnthropicMessages {
        return None;
    }
    let thinking = match (&frozen.variant, &frozen.reasoning) {
        (
            Some(FrozenVariant {
                request: VariantRequest::Anthropic { thinking, .. },
                ..
            }),
            _,
        ) => serde_json::json!({ "variant": thinking }),
        (_, ReasoningPolicy::AnthropicInterleaved { budget_tokens, .. }) => {
            serde_json::json!({ "budget_tokens": budget_tokens })
        }
        _ => serde_json::Value::Null,
    };
    Some(thinking.to_string())
}

/// The effort an Anthropic request sends at its top level: its reasoning variant's.
pub(crate) fn anthropic_effort(frozen: &FrozenRenderConfig) -> Option<&str> {
    match &frozen.variant {
        Some(FrozenVariant {
            request: VariantRequest::Anthropic { effort, .. },
            ..
        }) => effort.as_deref(),
        _ => None,
    }
}

fn same_anthropic_thinking(before: &FrozenRenderConfig, after: &FrozenRenderConfig) -> bool {
    before.family_id == after.family_id
        && before.wire_model_id == after.wire_model_id
        && thinking_mode(before) == thinking_mode(after)
}

/// Whether the next Anthropic config can keep the top-level thinking and effort and every
/// earlier per-message effort. If it can, a different effort is appended at the new user turn.
///
/// A run that follows the catalog can continue one that sent its own effort at the top level, or
/// none: it leaves the top level as it was and sends only its change with the new message.
pub fn anthropic_keeps_effort_prefix(
    before: &FrozenRenderConfig,
    after: &FrozenRenderConfig,
) -> bool {
    same_anthropic_thinking(before, after) && {
        let messages = per_message_effort(after);
        let follows_catalog = messages && follows_catalog_facts(after);
        (follows_catalog || messages == per_message_effort(before))
            && match (anthropic_effort(before), anthropic_effort(after)) {
                (Some(old), Some(new)) => old == new || messages,
                (None, None) => true,
                (None, Some(_)) => follows_catalog,
                // No per-message effort stands for "the model's own default".
                (Some(_), None) => false,
            }
    }
}

/// Reasoning efforts from least to most, as the providers spell them.
const EFFORT_ORDER: [&str; 7] = ["none", "minimal", "low", "medium", "high", "xhigh", "max"];

/// The effort a fork's ask sends for its answer alone, given its caller's `hint` (llm-runner
/// `fork_answer.effort_policy`), for a request whose run froze `frozen`: the hint, when it is
/// lower than the effort the run froze, the catalog said an effort change keeps the model's
/// cached prefix ([`keeps_cache`]), and the route has a form that changes the effort for one
/// answer without touching the request's own settings: Anthropic's per-message effort, or
/// OpenAI's input configuration update on a model that takes one. `None` otherwise, including
/// for an effort that can't be ordered against the hint: the ask then runs at the run's own
/// effort, never a guessed or a higher one.
pub fn answer_effort(frozen: &FrozenRenderConfig, hint: &str) -> Option<String> {
    let frozen_effort = match frozen.family_id {
        WireFamilyId::AnthropicMessages if per_message_effort(frozen) => anthropic_effort(frozen)?,
        WireFamilyId::OpenAiResponses | WireFamilyId::OpenAiResponsesChatgpt
            if keeps_cache(frozen)
                && crate::families::openai_responses_chatgpt::takes_effort_updates(frozen) =>
        {
            crate::families::openai_responses_chatgpt::responses_effort(frozen)?
        }
        _ => return None,
    };
    let rank = |effort: &str| EFFORT_ORDER.iter().position(|known| *known == effort);
    (rank(hint)? < rank(frozen_effort)?).then(|| hint.to_owned())
}

/// One run's effort change, sent as a per-message effort.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct EffortMessage {
    /// The position (a message's ordinal, else its index in the prompt) of the run's first user
    /// message. The effort message goes right after it, before the first message positioned
    /// later, so the reply to that message already uses the new effort.
    pub after: usize,
    pub effort: String,
}

/// How an Anthropic request sends the efforts of its runs: the effort its top level keeps and
/// the per-message changes after it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct EffortPlan {
    /// The effort in force when the newest run of cache-keeping changes began: the top level
    /// keeps it, so the cached prefix doesn't move. `None` when that run named no effort, which
    /// leaves the top level without one.
    pub top_level: Option<String>,
    pub messages: Vec<EffortMessage>,
}

#[cfg(test)]
thread_local! {
    /// How many episode configs this thread decoded, so a test can show that runs sharing one
    /// frozen config cost one decode.
    pub(crate) static CONFIGS_DECODED: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Each episode's frozen config, in the order of `episodes`; `None` when one doesn't read. The
/// episodes that share one frozen config share its decoded form, so a history whose settings
/// never changed decodes one config.
pub(crate) fn episode_configs(
    episodes: &[EpisodeRenderInput],
) -> Option<Vec<Rc<FrozenRenderConfig>>> {
    let mut decoded: HashMap<*const Value, Rc<FrozenRenderConfig>> = HashMap::new();
    episodes
        .iter()
        .map(
            |episode| match decoded.entry(Arc::as_ptr(&episode.frozen_config)) {
                Entry::Occupied(known) => Some(Rc::clone(known.get())),
                Entry::Vacant(new) => {
                    #[cfg(test)]
                    CONFIGS_DECODED.with(|count| count.set(count.get() + 1));
                    let config = FrozenRenderConfig::deserialize(&*episode.frozen_config).ok()?;
                    Some(Rc::clone(new.insert(Rc::new(config))))
                }
            },
        )
        .collect()
}

/// The per-message efforts an Anthropic request sends, read from its runs' frozen configs
/// (`opts.render_episodes`, oldest first, the request's own run last). `None` when the request
/// has no per-message effort to send, which renders the top-level effort as it always did.
///
/// Walking the runs, a run on another model, with other thinking, or whose own config can't send
/// a per-message effort, starts again from its own effort: that change was sent at the top level.
/// A run without an Anthropic effort (another family, or no effort variant) starts again too. The
/// next run with an effort anchors the top level, unless it follows the catalog and only its
/// effort is new: then the top level stays without one. Each later run whose effort differs from
/// the one in force adds a per-message effort. A recorded config that can't be decoded gives no plan.
pub(crate) fn anthropic_plan(
    frozen: &FrozenRenderConfig,
    opts: &CallOptions,
) -> Option<EffortPlan> {
    if frozen.family_id != WireFamilyId::AnthropicMessages || !per_message_effort(frozen) {
        return None;
    }
    let configs = episode_configs(&opts.render_episodes)?;
    // `None` while no run since the last reset has sent an effort: there is no top level to keep.
    let mut plan: Option<EffortPlan> = None;
    for (index, episode) in opts.render_episodes.episodes.iter().enumerate() {
        let config: &FrozenRenderConfig = &configs[index];
        let Some(effort) = anthropic_effort(config) else {
            plan = Some(EffortPlan {
                top_level: None,
                messages: Vec::new(),
            });
            continue;
        };
        let same_route = index > 0
            && if frozen.renderer_version >= 4 {
                anthropic_keeps_effort_prefix(&configs[index - 1], config)
            } else {
                // Older runs must reproduce their original effort projection.
                same_anthropic_thinking(&configs[index - 1], config)
            };
        match plan.as_mut() {
            Some(current) if same_route => {
                let in_force = current
                    .messages
                    .last()
                    .map(|message| message.effort.as_str())
                    .or(current.top_level.as_deref());
                if Some(effort) == in_force {
                    continue;
                }
                if per_message_effort(config) {
                    current.messages.push(EffortMessage {
                        after: episode.first_user.unwrap_or(episode.prompt_start),
                        effort: effort.to_owned(),
                    });
                    continue;
                }
            }
            _ => {}
        }
        plan = Some(EffortPlan {
            top_level: Some(effort.to_owned()),
            messages: Vec::new(),
        });
    }
    plan.filter(|plan| !plan.messages.is_empty())
}

#[cfg(test)]
#[path = "effort_change_tests.rs"]
mod tests;

pub(crate) fn has_plan_notes(opts: &CallOptions) -> bool {
    opts.prompt.iter().any(|message| {
        (message.tags.plan_note && !message.tags.legacy_plan_note)
            || message.tool_addition.is_some()
    })
}

/// Transcript ordinals stay stable as the window moves or the prompt inserts a note.
/// When the caller supplies no ordinals, keep the original prompt-index fallback.
pub(crate) fn positions(opts: &CallOptions) -> impl Fn(usize) -> Option<usize> + '_ {
    let has_ordinals = opts.prompt.iter().any(|message| message.ordinal.is_some());
    move |index| {
        opts.prompt[index]
            .ordinal
            .map(|ordinal| ordinal as usize)
            .or_else(|| (!has_ordinals).then_some(index))
    }
}

/// The slot before each visible conversation message (plus the tail) receives the effort
/// updates whose anchors the next positioned message has passed.
pub(crate) fn anthropic_slots<'a>(
    frozen: &FrozenRenderConfig,
    opts: &'a CallOptions,
    visible: &[usize],
    plan: Option<&'a EffortPlan>,
) -> Vec<Vec<&'a str>> {
    let mut pending = plan.into_iter().flat_map(|plan| &plan.messages).peekable();
    let mut slots = vec![Vec::new(); visible.len() + 1];
    let position = positions(opts);
    for (slot, &index) in visible.iter().enumerate() {
        if let Some(position) = position(index) {
            slots[slot].extend(std::iter::from_fn(|| {
                pending
                    .next_if(|effort| effort.after < position)
                    .map(|effort| effort.effort.as_str())
            }));
        }
    }
    let tail = &mut slots[visible.len()];
    tail.extend(pending.map(|effort| effort.effort.as_str()));
    if per_message_effort(frozen) {
        tail.extend(opts.render_episodes.answer_effort.as_deref());
    }
    slots
}

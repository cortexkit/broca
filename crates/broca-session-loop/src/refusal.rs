//! The client-side refusal fallback follows the schedule in `broca_core::refusal_fallback`.
//! A run whose provider froze a fallback model sends a step there while a refusal's schedule
//! says so. When the run's own model refuses a step with a content filter, the run re-sends
//! that same step there once. A run without a frozen fallback never takes any of these
//! paths, and its records stay unchanged.

use broca_core::provider::Provider;
use broca_core::refusal_fallback::{self, CommittedStep, StepRoute};
use broca_protocol::content::{AssistantMessage, ContentBlock};
use broca_protocol::request::{CallOptions, ModelHandle};
use broca_provider::wire::FrozenRenderConfig;
use broca_records::{record::RefusalFallbackSchedule, record::StepRouteReason};
use serde::Deserialize;

use crate::run::LoopError;
use crate::writer::Writer;

pub(crate) mod client;
pub(crate) mod return_path;
pub(crate) use return_path::is_reasoning;

/// When a step commits, and the cache lifetime its final request sent, when the provider knows
/// it: a `client`-mode round's idle clock runs on that lifetime.
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct CommitClock {
    pub now_ms: Option<u64>,
    pub sent_ttl_ms: Option<u64>,
}

/// The cache marker at the kept prefix of `kept` messages (whose digest is `digest`) on a request
/// of `opts`: only when the request extends that prefix unchanged, and only when its renderer
/// places declared markers (a request without a marker order ignores them, so none is declared
/// rather than one it would drop). `None` otherwise: the request back sends no marker there.
fn return_marker(
    opts: &CallOptions,
    kept: u64,
    digest: &str,
) -> Option<broca_protocol::request::DeclaredMessageMarker> {
    let kept = usize::try_from(kept).ok().filter(|kept| *kept > 0)?;
    (broca_provider::cache_markers::places_declared_markers(opts.marker_order_version)
        && kept < opts.prompt.len()
        && client::prefix_digest(&opts.prompt[..kept]) == digest)
        .then_some(broca_protocol::request::DeclaredMessageMarker {
            message_index: kept - 1,
            rank: 0,
        })
}

/// What a step's attempts record about its route (see [`Route::routing`]).
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct StepRouting<'a> {
    pub removed: &'a [broca_session_store::record::RemovedReasoning],
    pub routed_model: Option<&'a ModelHandle>,
}

/// Every refusal fallback `render` froze, with the render config each is sent with.
pub(crate) fn frozen_fallbacks(
    render: &serde_json::Value,
) -> impl Iterator<Item = (ModelHandle, &serde_json::Value)> {
    let targets = render
        .pointer("/refusal_fallback_plan/targets")
        .and_then(serde_json::Value::as_array);
    render
        .get("refusal_fallback")
        .into_iter()
        .chain(targets.into_iter().flatten())
        .filter_map(|fallback| {
            let model = ModelHandle::deserialize(fallback.get("model")?).ok()?;
            Some((model, fallback.get("frozen")?))
        })
}

/// Where one step goes.
pub(crate) struct Route {
    /// The model the run froze for refusals. `None` when it froze none.
    pub fallback: Option<ModelHandle>,
    pub route: StepRoute,
    pub reason: StepRouteReason,
    /// The step was refused and re-sent already, live or before a crash: it goes to the
    /// fallback, and a refusal there passes through rather than being re-sent again.
    pub resent: bool,
    /// The newest step's prompt fits the fallback model's window, so it may go there.
    pub fits: bool,
    /// A `client`-mode episode's round and refusal state; `None` on every other episode.
    pub client: Option<client::Client>,
    /// The fallback reasoning this step's request left out, which its attempts record.
    pub removed: Vec<broca_session_store::record::RemovedReasoning>,
    /// On an episode without a client plan (another mode, or a model with no table entry): a
    /// `client`-mode round an earlier episode left running, ended, for the step to record.
    /// Otherwise a later client episode would pick the round up again.
    pub ended_round: Option<RefusalFallbackSchedule>,
}

impl Route {
    pub fn fallback_target(&self) -> Option<ModelHandle> {
        (self.route == StepRoute::Fallback)
            .then(|| self.fallback.clone())
            .flatten()
    }

    /// Decides the step's route from the session's schedule before each step and tells the
    /// provider which model it renders for. No step goes to a fallback in `blocked`.
    pub fn decide<W: Writer, P: Provider>(
        writer: &W,
        provider: &P,
        step_id: u64,
        fallback_allowed: bool,
        blocked: &[ModelHandle],
        prompt: &[broca_protocol::Message],
        clock: impl FnOnce() -> client::Clock,
    ) -> Result<Self, LoopError> {
        if let Some(mut plan) = provider.refusal_fallback_plan() {
            plan.targets
                .retain(|target| !blocked.contains(&target.model));
            let left = &plan.targets;
            for (_, models) in &mut plan.routes {
                models.retain(|model| left.iter().any(|target| target.model.model_id == *model));
            }
            let clock = clock();
            return client::decide(
                writer.operations(),
                writer.conversation(),
                prompt,
                provider,
                plan,
                fallback_allowed,
                clock,
            );
        }
        let configured = provider.refusal_fallback_model();
        let fallback = configured
            .clone()
            .filter(|model| fallback_allowed && !blocked.contains(model));
        let operations = writer.operations();
        // A client round is one whose schedule names the refusal's category; the schedule a
        // legacy fallback writes never does.
        let ended_round = schedule_at(operations)?
            .filter(|schedule| {
                schedule.category.is_some() && refusal_fallback::round_running(Some(schedule))
            })
            .map(|schedule| refusal_fallback::end_round(&schedule, clock().now_ms));
        let (route, resent, fits) = decide_at(
            operations,
            step_id,
            fallback.is_some(),
            provider.refusal_fallback_context_limit(),
        )?;
        if configured.is_some() {
            provider.set_step_route(route);
        }
        Ok(Self {
            fallback,
            route,
            reason: if resent {
                StepRouteReason::Refusal
            } else {
                StepRouteReason::Schedule
            },
            resent,
            fits,
            client: None,
            removed: Vec::new(),
            ended_round,
        })
    }

    /// Applying a plan can clear notes the legacy fallback could not carry. That makes a
    /// refusal resend possible, but must not move the request that was tested before the apply.
    /// Client-mode retries select their targets when the refusal arrives. A fallback in `blocked`
    /// stays out: it can't be sent, so a refusal must not start a round for it either.
    pub fn refresh_legacy_resend<W: Writer, P: Provider>(
        &mut self,
        writer: &W,
        provider: &P,
        allowed: bool,
        blocked: &[ModelHandle],
    ) {
        if self.client.is_none() && self.route == StepRoute::Source {
            self.fallback = provider
                .refusal_fallback_model()
                .filter(|model| allowed && !blocked.contains(model));
            self.fits = fits_legacy_fallback(
                writer.operations(),
                provider.refusal_fallback_context_limit(),
            );
        }
    }

    /// The fallback model to re-send this step to, when the run's own model just refused it:
    /// a content filter on a step without tool calls, sent to the run's model, not re-sent
    /// before, and small enough for the fallback's window. `None` otherwise, and the answer
    /// commits as it is.
    pub fn resend_to(&self, message: &AssistantMessage, refused: bool) -> Option<&ModelHandle> {
        if self.client.is_some() {
            return None;
        }
        let fallback = self.fallback.as_ref()?;
        (refused
            && self.route == StepRoute::Source
            && message.tool_calls().next().is_none()
            && !self.resent
            && self.fits)
            .then_some(fallback)
    }

    /// What the step's attempts record about its route: the fallback reasoning its request left
    /// out and the fallback model, if the step was sent to one.
    pub fn routing(&self) -> StepRouting<'_> {
        StepRouting {
            removed: &self.removed,
            routed_model: self
                .fallback
                .as_ref()
                .filter(|_| self.route == StepRoute::Fallback),
        }
    }

    /// `opts` as a request to the step's model sends them: on the episode's own model rendered
    /// for Anthropic Messages (`signed_reasoning`, whatever the refusal mode: Anthropic's rule
    /// on mixed thinking holds for every such request), without the fallback reasoning
    /// `return_path` leaves out; and on the first step back after a `client`-mode round, with the
    /// cache marker at the prefix the model kept. A request for another wire family keeps every
    /// block.
    pub fn prepare(
        &mut self,
        conversation: &broca_session_store::fold::conversation::Conversation,
        sealed: &[std::sync::Arc<crate::compaction::sealed::SealedEntry>],
        mut opts: CallOptions,
        signed_reasoning: bool,
    ) -> CallOptions {
        if self.route == StepRoute::Source && signed_reasoning {
            self.removed = return_path::strip(conversation, sealed, &mut opts.prompt);
        }
        self.mark_return(opts)
    }

    /// The positions of the reasoning a fallback target wrote in a committed answer of
    /// `content`: every reasoning block of a `client`-mode step a target answered, after the
    /// blocks of the refused answer it continued.
    pub fn fallback_reasoning(&self, content: &[ContentBlock]) -> Vec<u32> {
        let Some(client) = self
            .client
            .as_ref()
            .filter(|_| self.route == StepRoute::Fallback)
        else {
            return Vec::new();
        };
        let from = client.continued_from.unwrap_or(0);
        (from..content.len())
            .filter(|at| return_path::is_reasoning(&content[*at]))
            .map(|at| at as u32)
            .collect()
    }

    /// `opts` with the cache marker the first step back after a `client`-mode round puts at
    /// the prefix its episode's own model kept (see [`return_marker`]).
    fn mark_return(&self, mut opts: CallOptions) -> CallOptions {
        if let Some((kept, digest)) = self.client.as_ref().and_then(client::Client::return_marker) {
            if let Some(marker) = return_marker(&opts, kept, digest) {
                opts.declared_markers.push(marker);
            }
        }
        opts
    }

    /// Sends the rest of this step to the fallback, after its refusal is durable.
    pub fn reroute<P: Provider>(&mut self, provider: &P) {
        self.route = StepRoute::Fallback;
        self.reason = StepRouteReason::Refusal;
        self.resent = true;
        provider.set_step_route(StepRoute::Fallback);
    }

    /// The model that answers the step: the fallback on a fallback step, else `model`.
    pub fn model<'a>(&'a self, model: &'a ModelHandle) -> &'a ModelHandle {
        match (&self.fallback, self.route) {
            (Some(fallback), StepRoute::Fallback) => fallback,
            _ => model,
        }
    }

    /// What the committed step records about the fallback, and whether it is a refusal after
    /// a completed tool call: that one commits as a tool step and arms the schedule, so the
    /// next step goes to the fallback. `now` is the time the schedule records.
    pub fn committed<W: Writer>(
        &self,
        writer: &W,
        model: &ModelHandle,
        message: &AssistantMessage,
        refused: bool,
        served_model: Option<&str>,
        clock: CommitClock,
    ) -> Result<Committed, LoopError> {
        let now = clock.now_ms;
        if let Some(state) = &self.client {
            return state.committed(self, writer, model, message, refused, clock);
        }
        let Some(fallback) = &self.fallback else {
            return Ok(Committed {
                schedule: self.ended_round.clone(),
                ..Committed::default()
            });
        };
        let current = schedule(writer)?;
        let after_tool_use =
            self.route == StepRoute::Source && refused && message.tool_calls().next().is_some();
        let next = if after_tool_use {
            Some(refusal_fallback::on_source_refusal(
                current.as_ref(),
                model,
                fallback,
                now,
            ))
        } else {
            // A handoff is not a clean reply from the run's own model, even when the model it
            // handed to has the requested model's name.
            let served_by_server_side_fallback = served_model.is_some()
                || message
                    .content
                    .iter()
                    .any(|block| matches!(block, ContentBlock::ProviderFallback { .. }));
            refusal_fallback::on_step_committed(
                current.as_ref(),
                CommittedStep {
                    route: self.route,
                    refused,
                    served_by_server_side_fallback,
                },
                now,
            )
        };
        Ok(Committed {
            route: (self.route == StepRoute::Fallback).then(|| broca_records::record::StepRoute {
                model: fallback.clone(),
                reason: self.reason,
            }),
            schedule: next,
            after_tool_use,
        })
    }
}

fn decide_at(
    operations: &broca_session_store::fold::operations::Operations,
    step_id: u64,
    available: bool,
    limit: Option<u64>,
) -> Result<(StepRoute, bool, bool), LoopError> {
    let resent = operations
        .run
        .as_ref()
        .is_some_and(|run| run.refused_step == Some(step_id));
    let fits = fits_legacy_fallback(operations, limit);
    let scheduled = resent
        || refusal_fallback::route(schedule_at(operations)?.as_ref(), true) == StepRoute::Fallback;
    let route = if available && scheduled && fits {
        StepRoute::Fallback
    } else {
        StepRoute::Source
    };
    Ok((route, resent, fits))
}

fn fits_legacy_fallback(
    operations: &broca_session_store::fold::operations::Operations,
    limit: Option<u64>,
) -> bool {
    limit
        .zip(previous_fill(operations))
        .is_none_or(|(limit, fill)| fill < limit)
}

/// The route at a durable request cut, without changing a live provider's state.
pub(crate) fn recorded_route(
    operations: &broca_session_store::fold::operations::Operations,
    config: &serde_json::Value,
    step: u64,
    opts: &CallOptions,
) -> Result<Option<broca_records::record::StepRoute>, LoopError> {
    if !carries_notes(config, opts) {
        return Ok(None);
    }
    let Some(fallback) = config
        .get("refusal_fallback")
        .filter(|fallback| !fallback.is_null())
    else {
        return Ok(None);
    };
    let limit = fallback
        .get("context_limit")
        .and_then(serde_json::Value::as_u64);
    let (route, resent, _) = decide_at(operations, step, true, limit)?;
    if route == StepRoute::Source {
        return Ok(None);
    }
    let model = serde_json::from_value(fallback["model"].clone())
        .map_err(|error| LoopError::Parts(format!("the frozen fallback model: {error}")))?;
    Ok(Some(broca_records::record::StepRoute {
        model,
        reason: if resent {
            StepRouteReason::Refusal
        } else {
            StepRouteReason::Schedule
        },
    }))
}

/// A recorded step's route, with its request prepared as the live step prepared it (see
/// [`Route::prepare`]), so a rebuilt request has the bytes the attempt sent. A `client`-mode
/// step went where its attempt recorded (`routed_model`, absent on a request to the episode's
/// own model); any other episode's route is decided again from the session's state as of the
/// step. A request to the episode's own model rendered for Anthropic Messages leaves out the
/// fallback reasoning the live request left out, `sealed` holding the messages from before the
/// window that it sent with reasoning, and a `client`-mode first request back carries
/// the cache marker at the prefix its round kept, under the same checks.
pub(crate) fn recorded_prepare(
    conversation: &broca_session_store::fold::conversation::Conversation,
    sealed: &[std::sync::Arc<crate::compaction::sealed::SealedEntry>],
    operations: &broca_session_store::fold::operations::Operations,
    config: &serde_json::Value,
    step: u64,
    attempt: &broca_session_store::record::Attempt,
    opts: &mut CallOptions,
) -> Result<Option<broca_records::record::StepRoute>, LoopError> {
    let frozen = FrozenRenderConfig::deserialize(config).ok();
    let client = frozen
        .as_ref()
        .is_some_and(|frozen| frozen.refusal_fallback_plan.is_some());
    let route = if client {
        attempt
            .telemetry
            .as_ref()
            .and_then(|telemetry| {
                serde_json::from_value::<ModelHandle>(
                    telemetry.parse().get("routed_model")?.clone(),
                )
                .ok()
            })
            .map(|model| broca_records::record::StepRoute {
                model,
                reason: StepRouteReason::Schedule,
            })
    } else {
        recorded_route(operations, config, step, opts)?
    };
    if route.is_some() {
        return Ok(route);
    }
    if frozen
        .as_ref()
        .is_some_and(|frozen| frozen.family_id.thinking_is_prefix_bound())
    {
        return_path::strip(conversation, sealed, &mut opts.prompt);
    }
    if client {
        // The round the step went back after is over in the state as of the step, or the live
        // decision ended it; either way it still holds the prefix it kept.
        let kept = schedule_at(operations)?.and_then(|schedule| {
            schedule
                .kept_prefix_messages
                .zip(schedule.kept_prefix_digest)
        });
        if let Some(marker) = kept.and_then(|(kept, digest)| return_marker(opts, kept, &digest)) {
            opts.declared_markers.push(marker);
        }
    }
    Ok(None)
}

pub(crate) fn carries_notes(config: &serde_json::Value, opts: &CallOptions) -> bool {
    if !opts
        .prompt
        .iter()
        .any(|message| message.tags.plan_note || message.tool_addition.is_some())
    {
        return true;
    }
    let Ok(frozen) = FrozenRenderConfig::deserialize(config) else {
        return false;
    };
    frozen.refusal_fallback.as_deref().is_some_and(|fallback| {
        fallback.frozen.family_id == frozen.family_id
            && broca_provider::turn_system::tool_addition::route_carries(
                &fallback.frozen,
                &fallback.model.provider_module_id,
                opts,
            )
    })
}

pub(crate) fn has_configured_fallback(provider: &impl Provider) -> bool {
    provider.refusal_fallback_model().is_some() || provider.refusal_fallback_plan().is_some()
}

/// What a committed step records about the refusal fallback.
#[derive(Default)]
pub(crate) struct Committed {
    /// The fallback model and why the step went there, on a fallback step.
    pub route: Option<broca_records::record::StepRoute>,
    /// The session's schedule after the step, while one exists.
    pub schedule: Option<RefusalFallbackSchedule>,
    pub after_tool_use: bool,
}

/// The session's refusal-fallback schedule.
pub(crate) fn schedule<W: Writer>(
    writer: &W,
) -> Result<Option<RefusalFallbackSchedule>, LoopError> {
    schedule_at(writer.operations())
}

/// The prompt the session's last request filled, as the provider measured it.
fn previous_fill(operations: &broca_session_store::fold::operations::Operations) -> Option<u64> {
    operations
        .estimate
        .as_ref()
        .map(crate::compaction::history)
        .and_then(|history| history.previous_native_usage)
        .and_then(|usage| usage.fill_tokens())
}

fn schedule_at(
    operations: &broca_session_store::fold::operations::Operations,
) -> Result<Option<RefusalFallbackSchedule>, LoopError> {
    operations
        .refusal_schedule
        .clone()
        .map(serde_json::from_value)
        .transpose()
        .map_err(|e| LoopError::Parts(format!("refusal-fallback schedule: {e}")))
}

#[cfg(test)]
mod return_marker_tests {
    use super::*;
    use broca_protocol::content::{Message, Role};

    fn text(role: Role, text: &str) -> Message {
        Message::new(role, vec![ContentBlock::Text { text: text.into() }])
    }

    fn opts(prompt: Vec<Message>, order: Option<u32>) -> CallOptions {
        let mut opts = CallOptions::new(prompt);
        opts.marker_order_version = order;
        opts
    }

    /// The request back marks the kept prefix only when its prompt extends that prefix
    /// unchanged and its renderer places declared markers; a prefix a view rewrote, or one
    /// that no longer fits, gets no marker rather than one in the wrong place.
    #[test]
    fn the_return_marker_needs_the_kept_prefix_unchanged_and_a_marker_order() {
        let kept = vec![text(Role::User, "a"), text(Role::Assistant, "b")];
        let digest = client::prefix_digest(&kept);
        let mut grown = kept.clone();
        grown.push(text(Role::User, "c"));
        assert_eq!(
            return_marker(&opts(grown.clone(), Some(1)), 2, &digest),
            Some(broca_protocol::request::DeclaredMessageMarker {
                message_index: 1,
                rank: 0,
            })
        );
        let mut rewritten = grown.clone();
        rewritten[0] = text(Role::User, "a, summarized");
        assert_eq!(return_marker(&opts(rewritten, Some(1)), 2, &digest), None);
        let mut shifted = grown.clone();
        shifted.remove(0);
        shifted.push(text(Role::Assistant, "d"));
        assert_eq!(return_marker(&opts(shifted, Some(1)), 2, &digest), None);
        assert_eq!(return_marker(&opts(grown.clone(), None), 2, &digest), None);
        assert_eq!(return_marker(&opts(kept, Some(1)), 2, &digest), None);
    }
}

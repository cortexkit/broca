//! A `client`-mode episode's refusal round, on top of the schedule transitions in
//! `broca_core::refusal_fallback::client`.
//!
//! Before each step the round decides where the step goes: to the round's serving model while
//! the round runs and can go on, else to the episode's own model. A round that can't go on
//! (its clock ran out, the step is sent on another account or with another compaction view than
//! the round's last step, the serving model can't take the request, or the plan no longer lets
//! the step go there) ends before the step. The round also ends when the latest assistant message
//! still carries the source model's signed reasoning: the fallback cannot read it. The next
//! step tries the source model again and records the resulting schedule. What a refusal
//! on the episode's own model does (retried and served, deferred to the next request, or left
//! standing) is decided by the run loop and recorded here, and the step's commit turns it into
//! the schedule the step records.

use super::*;
use broca_core::refusal_fallback::{ClientPlan, ClientTarget};

/// The time a decision is made at, the cache lifetime the step asks for, which a round step's
/// idle clock uses, and the provider account the step is sent on, when the run names one.
#[derive(Debug, Clone, Default)]
pub(crate) struct Clock {
    pub now_ms: Option<u64>,
    pub ttl_ms: Option<u64>,
    pub account: Option<String>,
}

/// What a refusal on the episode's own model did, as the run loop decided it.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) enum Refusal {
    /// The step wasn't refused on the episode's own model.
    #[default]
    None,
    /// An in-request retry was served by `target`: the step's answer is the target's, and a
    /// round starts on it.
    Served {
        target: ModelHandle,
        category: String,
    },
    /// The refusal stands for its step, and a round starts with the next request, on the first
    /// of the category's targets that can take it then (`first` is the first that could now).
    Deferred {
        first: ModelHandle,
        category: String,
    },
    /// The refusal stands and starts no round.
    Stood,
}

pub(crate) struct Client {
    pub plan: ClientPlan,
    clock: Clock,
    /// The schedule the step starts from when the decision ended the round before it.
    start: Option<RefusalFallbackSchedule>,
    /// The round ended because the latest assistant message still has the source's reasoning.
    pub probe_for_reasoning: bool,
    pub refusal: Refusal,
    /// How many prompt messages the refused request held, which a round it starts keeps as
    /// the episode's own model's prefix.
    pub kept_prefix: Option<u64>,
    /// The digest of that prefix (see [`prefix_digest`]).
    pub kept_digest: Option<String>,
    /// On the first step back to the episode's own model after a round, the prefix it kept and
    /// its digest: the step marks it for the cache so the model reads it again, when its prompt
    /// still starts with that prefix.
    return_marker: Option<(u64, String)>,
    /// On a served retry that continued the refused answer: how many of the answer's blocks
    /// the episode's own model wrote before the fallback target took over.
    pub continued_from: Option<usize>,
    /// The version of the compaction view the step is sent with, 0 when none was applied.
    view: u64,
}

impl Client {
    /// The prefix the first step back after a round marks for the cache, on that step.
    pub fn return_marker(&self) -> Option<(u64, &str)> {
        self.return_marker
            .as_ref()
            .map(|(kept, digest)| (*kept, digest.as_str()))
    }

    /// The first of `models` (plan target ids, in order) that can take a request of `input`
    /// tokens, not counting `tried`.
    pub fn first_fitting<'a>(
        &'a self,
        models: &'a [String],
        input: Option<u64>,
        tried: &'a [String],
    ) -> Option<&'a ClientTarget> {
        models
            .iter()
            .filter(|model| !tried.contains(model))
            .filter_map(|model| self.plan.target(model))
            .find(|target| fits(target, input))
    }

    /// The schedule and route facts the step records, from what the step did.
    pub fn committed<W: Writer>(
        &self,
        route: &Route,
        writer: &W,
        model: &ModelHandle,
        message: &AssistantMessage,
        refused: bool,
        clock: super::CommitClock,
    ) -> Result<Committed, LoopError> {
        let now = clock.now_ms;
        let base = match &self.start {
            Some(start) => Some(start.clone()),
            None => schedule(writer)?,
        };
        // The lifetime the step's final request sent wins over the one the episode asks for:
        // a request that placed no cache marker is kept warm for the default five minutes only.
        let ttl = clock.sent_ttl_ms.or(self.clock.ttl_ms);
        // A round's step records the account and view it was sent with, which the next step
        // compares its own against.
        let stamp = |schedule: &mut RefusalFallbackSchedule| {
            if refusal_fallback::round_running(Some(schedule)) {
                schedule.round_account = self.clock.account.clone();
                schedule.round_view = Some(self.view);
            }
        };
        let tool_calls = message.tool_calls().next().is_some();
        let serving = route
            .fallback
            .clone()
            .filter(|_| route.route == StepRoute::Fallback);
        let mut committed = Committed::default();
        match &self.refusal {
            Refusal::Served { target, category } => {
                let mut schedule = refusal_fallback::on_retry_served(
                    base.as_ref(),
                    model,
                    target,
                    category,
                    now,
                    ttl,
                );
                schedule.kept_prefix_messages = self.kept_prefix;
                schedule.kept_prefix_digest = self.kept_digest.clone();
                stamp(&mut schedule);
                committed.schedule = Some(schedule);
                committed.route = Some(broca_records::record::StepRoute {
                    model: target.clone(),
                    reason: StepRouteReason::Refusal,
                });
            }
            Refusal::Deferred { first, category } => {
                let mut schedule = refusal_fallback::on_deferred_refusal(
                    base.as_ref(),
                    model,
                    first,
                    category,
                    now,
                    ttl,
                );
                schedule.kept_prefix_messages = self.kept_prefix;
                schedule.kept_prefix_digest = self.kept_digest.clone();
                stamp(&mut schedule);
                committed.schedule = Some(schedule);
                committed.after_tool_use = tool_calls;
            }
            Refusal::Stood => {
                committed.schedule = refusal_fallback::on_standing_refusal(base.as_ref(), now);
                committed.after_tool_use = tool_calls;
            }
            Refusal::None => match (serving, base) {
                (Some(serving), Some(base)) if !refused => {
                    let mut schedule = refusal_fallback::on_round_step(&base, &serving, now, ttl);
                    stamp(&mut schedule);
                    committed.schedule = Some(schedule);
                    committed.route = Some(broca_records::record::StepRoute {
                        model: serving,
                        reason: StepRouteReason::Schedule,
                    });
                }
                (serving, base) => {
                    committed.schedule = refusal_fallback::on_step_committed(
                        base.as_ref(),
                        CommittedStep {
                            route: if serving.is_some() {
                                StepRoute::Fallback
                            } else {
                                StepRoute::Source
                            },
                            refused,
                            served_by_server_side_fallback: false,
                        },
                        now,
                    );
                    // The first answer back from the episode's own model read its kept prefix
                    // again; later steps mark nothing.
                    if let Some(schedule) = committed.schedule.as_mut().filter(|_| !refused) {
                        if serving.is_none() {
                            schedule.kept_prefix_messages = None;
                            schedule.kept_prefix_digest = None;
                        }
                    }
                    committed.route = serving.map(|model| broca_records::record::StepRoute {
                        model,
                        reason: StepRouteReason::Schedule,
                    });
                }
            },
        }
        Ok(committed)
    }
}

/// A digest of `messages` as the cache sees them (each one's role and content), which tells the
/// first request back whether its prompt still starts with the prefix a round kept.
pub(crate) fn prefix_digest(messages: &[broca_protocol::Message]) -> String {
    use sha2::Digest as _;
    let mut hasher = sha2::Sha256::new();
    for message in messages {
        let bytes = serde_json::to_vec(&(&message.role, &message.content))
            .expect("a message's role and content serialize");
        hasher.update((bytes.len() as u64).to_le_bytes());
        hasher.update(&bytes);
    }
    format!("{:x}", hasher.finalize())
}

/// Whether `target` can take a request of `input` tokens: its window is unknown, the input is,
/// or the input is below it.
fn fits(target: &ClientTarget, input: Option<u64>) -> bool {
    target
        .context_limit
        .zip(input)
        .is_none_or(|(limit, input)| input < limit)
}

/// Where a `client`-mode episode's next step goes (see the module doc).
pub(super) fn decide<P: Provider>(
    operations: &broca_session_store::fold::operations::Operations,
    conversation: &broca_session_store::fold::conversation::Conversation,
    prompt: &[broca_protocol::Message],
    provider: &P,
    plan: ClientPlan,
    fallback_allowed: bool,
    clock: Clock,
) -> Result<Route, LoopError> {
    let current = schedule_at(operations)?;
    let clock_now = clock.now_ms;
    let view = operations
        .view_applied
        .as_ref()
        .map_or(0, |applied| applied.view.version);
    let fill = previous_fill(operations);
    let mut client = Client {
        plan,
        clock,
        start: None,
        probe_for_reasoning: false,
        refusal: Refusal::None,
        kept_prefix: None,
        kept_digest: None,
        return_marker: None,
        continued_from: None,
        view,
    };
    let mut serving = None;
    if let Some(schedule) = current
        .as_ref()
        .filter(|s| refusal_fallback::round_running(Some(s)))
    {
        let models = if schedule.deferred {
            client
                .plan
                .targets_for(schedule.category.as_deref())
                .to_vec()
        } else {
            vec![schedule.fallback.model_id.clone()]
        };
        let candidate = client
            .first_fitting(&models, fill, &[])
            .map(|target| target.model.clone());
        // The round ends before a step sent on another account, or with another compaction
        // view applied, than its last step: a request the round's model hasn't seen.
        let moved = schedule.round_account.as_deref().is_some_and(|account| {
            client.clock.account.as_deref().is_none_or(|current| {
                !broca_records::account_identity::same_account(account, current)
            })
        });
        let viewed = schedule.round_view.is_some_and(|version| version != view);
        match candidate {
            Some(model)
                if fallback_allowed
                    && !moved
                    && !viewed
                    && !refusal_fallback::idle_expired(schedule, clock_now) =>
            {
                if provider.reasoning_is_prefix_bound()
                    && return_path::latest_has_source_reasoning(
                        conversation,
                        prompt,
                        &schedule.source,
                    )
                {
                    client.probe_for_reasoning = true;
                    client.start = Some(refusal_fallback::end_round(schedule, clock_now));
                } else {
                    serving = Some(model);
                }
            }
            _ => client.start = Some(refusal_fallback::end_round(schedule, clock_now)),
        }
    }
    if serving.is_none() {
        let after = client.start.as_ref().or(current.as_ref());
        client.return_marker = after
            .filter(|schedule| !refusal_fallback::round_running(Some(schedule)))
            .and_then(|schedule| {
                schedule
                    .kept_prefix_messages
                    .zip(schedule.kept_prefix_digest.clone())
            });
    }
    provider.set_fallback_target(serving.as_ref().map(|model| model.model_id.as_str()));
    let route = if serving.is_some() {
        StepRoute::Fallback
    } else {
        StepRoute::Source
    };
    provider.set_step_route(route);
    Ok(Route {
        fallback: serving,
        route,
        reason: StepRouteReason::Schedule,
        resent: false,
        fits: true,
        client: Some(client),
        removed: Vec::new(),
        ended_round: None,
    })
}

#[cfg(test)]
#[path = "client_tests.rs"]
mod tests;

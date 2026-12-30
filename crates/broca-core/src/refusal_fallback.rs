//! The client-side refusal-fallback schedule for Anthropic runs, as pure transitions over the
//! values the log records (`RefusalFallbackSchedule`). No I/O: replay folds the same transitions
//! from the records that the run loop applies live, so a restart or resume reaches the same
//! schedule.
//!
//! The schedule mirrors the OpenCode Anthropic plugin's client fallback. After the source model
//! refuses (`stop_reason: "refusal"`), the next 10 responses come from the fallback model. Then
//! the session probes the source again. A refusal during the probe, before ten clean source
//! responses, doubles the next round (20, then 40 at most); ten clean source responses make the
//! next refusal start again at 10. A refusal on the fallback model neither counts nor chains to
//! another model. The fallback model is an input: the run freezes it, the schedule only records
//! it.

use broca_protocol::request::ModelHandle;
use broca_records::{record::RefusalFallbackPhase, record::RefusalFallbackSchedule};

mod client;
pub use client::*;

/// Committed fallback responses in a round before the first doubling.
pub const ROUND_STEPS: u32 = 10;
/// Clean source responses after a round that make the next refusal start again at
/// [`ROUND_STEPS`]; also the cap on the probe's count.
pub const CLEAN_TO_RESET: u32 = 10;
/// How many times a round can double: 10, 20, then 40.
pub const MAX_DOUBLINGS: u8 = 2;
/// A schedule untouched this long is cleared when the next episode is admitted.
pub const IDLE_EXPIRY_MS: u64 = 24 * 60 * 60 * 1000;

/// Which model a step is sent to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StepRoute {
    /// The episode's own model.
    Source,
    /// The schedule's fallback model.
    Fallback,
}

/// A session's refusal-handling choice (`anthropic_fallbacks.mode`), frozen per episode.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RefusalFallbackMode {
    /// broca retries a refusal on a fallback target and runs refusal rounds. Requests still
    /// send the `anthropic-beta` flag that lets Anthropic describe a refusal's fallback options,
    /// but leave out `fallbacks: "default"`, so Anthropic never hands the refusal on itself.
    Client,
    /// Anthropic hands a refusal on to another model itself (`fallbacks: "default"`); broca
    /// never retries one or starts a round.
    Server,
    /// Nobody retries a refusal: it stands.
    Off,
}

impl RefusalFallbackMode {
    /// The setting's spelling.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Client => "client",
            Self::Server => "server",
            Self::Off => "off",
        }
    }
}

/// Refusal state at a materialized log boundary. The outer store value is optional:
/// absent metadata means an older writer did not record it, not an empty schedule.
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct RefusalReplayState {
    pub schedule: Option<RefusalFallbackSchedule>,
    pub refused_steps: std::collections::BTreeSet<broca_protocol::StepId>,
}

/// How a committed step ended, as the schedule needs it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CommittedStep {
    /// Where the step was sent.
    pub route: StepRoute,
    /// The step ended `content_filter` (a refusal that committed instead of being re-sent).
    pub refused: bool,
    /// An Anthropic server-side fallback served the step with another model.
    pub served_by_server_side_fallback: bool,
}

/// The schedule after the source model refuses a step. `previous` is the session's schedule
/// before the refusal, if any; `fallback` is the model the run froze for refusals; `at_ms` is
/// the time of the record that will carry the result.
pub fn on_source_refusal(
    previous: Option<&RefusalFallbackSchedule>,
    source: &ModelHandle,
    fallback: &ModelHandle,
    at_ms: Option<u64>,
) -> RefusalFallbackSchedule {
    let re_refusals = match previous {
        None => 0,
        // Ten clean source responses since the last round: the streak resets.
        Some(RefusalFallbackSchedule {
            phase: RefusalFallbackPhase::Probe { clean },
            ..
        }) if *clean >= CLEAN_TO_RESET => 0,
        Some(previous) => previous.re_refusals.saturating_add(1).min(MAX_DOUBLINGS),
    };
    RefusalFallbackSchedule {
        source: source.clone(),
        fallback: fallback.clone(),
        phase: RefusalFallbackPhase::Fallback {
            remaining: ROUND_STEPS << re_refusals.min(MAX_DOUBLINGS),
        },
        re_refusals,
        updated_at_ms: at_ms.or(previous.and_then(|previous| previous.updated_at_ms)),
        category: None,
        deferred: false,
        idle_ttl_ms: None,
        idle_since_ms: None,
        kept_prefix_messages: None,
        round_account: None,
        round_view: None,
        kept_prefix_digest: None,
    }
}

/// The schedule after a step commits. `None` stays `None`: only a refusal arms a schedule.
pub fn on_step_committed(
    schedule: Option<&RefusalFallbackSchedule>,
    step: CommittedStep,
    at_ms: Option<u64>,
) -> Option<RefusalFallbackSchedule> {
    let mut next = schedule?.clone();
    next.phase = match (next.phase, step.route) {
        // A refusal on the fallback model passes through: no count, no chain.
        (phase, StepRoute::Fallback) if step.refused => phase,
        (RefusalFallbackPhase::Fallback { remaining }, StepRoute::Fallback) => {
            match remaining.saturating_sub(1) {
                0 => RefusalFallbackPhase::Probe { clean: 0 },
                remaining => RefusalFallbackPhase::Fallback { remaining },
            }
        }
        // A step can reach the source during a round only when it was not eligible for the
        // fallback (for example a prompt larger than the fallback's context); it does not move
        // the round.
        (phase @ RefusalFallbackPhase::Fallback { .. }, StepRoute::Source) => phase,
        (phase @ RefusalFallbackPhase::Probe { .. }, StepRoute::Source) if step.refused => phase,
        // A source response a server-side fallback served is not a clean source response.
        (RefusalFallbackPhase::Probe { .. }, StepRoute::Source)
            if step.served_by_server_side_fallback =>
        {
            RefusalFallbackPhase::Probe { clean: 0 }
        }
        (RefusalFallbackPhase::Probe { clean }, StepRoute::Source) => RefusalFallbackPhase::Probe {
            clean: clean.saturating_add(1).min(CLEAN_TO_RESET),
        },
        // Only a round routes to the fallback; a probe step sent there is left as it is.
        (phase @ RefusalFallbackPhase::Probe { .. }, StepRoute::Fallback) => phase,
    };
    if at_ms.is_some() {
        next.updated_at_ms = at_ms;
    }
    Some(next)
}

/// The schedule a newly admitted episode starts from: cleared when the episode runs another
/// source model, or when it is admitted more than [`IDLE_EXPIRY_MS`] after the schedule last
/// changed. An episode or schedule without a time keeps the schedule.
pub fn on_episode_admitted(
    schedule: Option<RefusalFallbackSchedule>,
    model: &ModelHandle,
    admitted_at_ms: Option<u64>,
) -> Option<RefusalFallbackSchedule> {
    let schedule = schedule?;
    if &schedule.source != model {
        return None;
    }
    if let (Some(now), Some(updated)) = (admitted_at_ms, schedule.updated_at_ms) {
        if now.saturating_sub(updated) > IDLE_EXPIRY_MS {
            return None;
        }
    }
    Some(schedule)
}

/// A `client`-mode episode's fallback table: for each requested model, the refusal categories it
/// has fallbacks for and their targets, in the order they are tried. Anthropic names the
/// category on the refusal (`stop_details.category`): `bio`, `cyber`, `cryptanalysis`, or
/// `frontier_llm` for research on training large models. A refusal of any other category, of one
/// a model has no targets for, or of none, stands. The table matches the one in anthropic-auth
/// 2.27.0 (`refusalFallbacks` in its `model-capabilities.ts`), so that a Claude model behaves the
/// same in every harness. That one has no per-model override, so this is fixed here rather than
/// read from settings.
pub const CLIENT_FALLBACK_TABLE: &[(&str, ClientFallbackRoutes)] = &[
    ("claude-fable-5", FABLE_ROUTES),
    ("claude-fable-5-1", FABLE_ROUTES),
    ("claude-fable-5-2", FABLE_ROUTES),
    (
        "claude-opus-5-6",
        &[
            ("bio", &["claude-opus-5", "claude-opus-4-8"]),
            ("cyber", &["claude-opus-4-8", "claude-opus-5"]),
            ("cryptanalysis", &["claude-opus-5-5"]),
            ("frontier_llm", &["claude-opus-5-5"]),
        ],
    ),
    (
        "claude-opus-5-5",
        &[
            ("bio", &["claude-opus-4-8", "claude-opus-5"]),
            ("cyber", &["claude-opus-4-8", "claude-opus-5"]),
            ("cryptanalysis", &["claude-opus-5"]),
            ("frontier_llm", &["claude-opus-5"]),
        ],
    ),
    (
        "claude-opus-5",
        &[
            ("bio", &["claude-opus-4-8"]),
            ("cyber", &["claude-opus-4-8"]),
        ],
    ),
    // `cyber` and `frontier_llm` have Sonnet 5 as their target, which takes neither system messages
    // nor an effort per message, so a request can't be sent there as it is.
    (
        "claude-sonnet-5-6",
        &[
            ("bio", &["claude-sonnet-5-5"]),
            ("cryptanalysis", &["claude-sonnet-5-5"]),
        ],
    ),
];

/// One requested model's routes: each refusal category and its targets, in the order tried.
pub type ClientFallbackRoutes = &'static [(&'static str, &'static [&'static str])];

const FABLE_ROUTES: ClientFallbackRoutes = &[
    ("bio", &["claude-opus-5", "claude-opus-4-8"]),
    ("cyber", &["claude-opus-4-8", "claude-opus-5"]),
];

/// The provider every table model belongs to: a fallback runs on the same Claude account.
pub const CLIENT_FALLBACK_PROVIDER: &str = "anthropic";

/// `model`'s routes in [`CLIENT_FALLBACK_TABLE`], or `None` for a model with no client fallback.
pub fn client_fallback_routes(model: &str) -> Option<ClientFallbackRoutes> {
    CLIENT_FALLBACK_TABLE
        .iter()
        .find(|(source, _)| *source == model)
        .map(|(_, routes)| *routes)
}

/// A `client`-mode episode's fallback plan as the run loop reads it: for each routed refusal
/// category, the target models in the order they are tried, and what the loop needs to know
/// about each target. The provider holds each target's render config.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClientPlan {
    pub routes: Vec<(String, Vec<String>)>,
    pub targets: Vec<ClientTarget>,
}

/// One fallback target of a [`ClientPlan`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClientTarget {
    pub model: ModelHandle,
    /// The target's context window, when the catalog knew it at admission. A request that
    /// doesn't fit it isn't sent there.
    pub context_limit: Option<u64>,
}

impl ClientPlan {
    /// The target model ids for a refusal of `category`, in the order they are tried. Empty
    /// when the category has no route, or the refusal named none.
    pub fn targets_for(&self, category: Option<&str>) -> &[String] {
        category
            .and_then(|category| self.routes.iter().find(|(routed, _)| routed == category))
            .map_or(&[], |(_, targets)| targets.as_slice())
    }

    pub fn target(&self, model: &str) -> Option<&ClientTarget> {
        self.targets
            .iter()
            .find(|target| target.model.model_id == model)
    }
}

/// Where the next step goes: the fallback model while a round is running and the run is
/// eligible for the fallback, the source otherwise.
pub fn route(schedule: Option<&RefusalFallbackSchedule>, eligible: bool) -> StepRoute {
    match schedule.map(|schedule| schedule.phase) {
        Some(RefusalFallbackPhase::Fallback { remaining }) if eligible && remaining > 0 => {
            StepRoute::Fallback
        }
        _ => StepRoute::Source,
    }
}

/// What a durable step records about how it was served: the client-side fallback route's
/// model, if the step was routed there; the model a server-side fallback served the response
/// with; the step's usage; and each model's iterations when the provider split it.
#[derive(Debug, Clone, Copy)]
pub struct StepServing<'a> {
    pub route_model: Option<&'a ModelHandle>,
    pub served_model: Option<&'a str>,
    pub usage: broca_protocol::Usage,
    pub iterations: Option<&'a [broca_protocol::usage::UsageIteration]>,
}

impl<'a> StepServing<'a> {
    /// What a spend-fact builder's step record says about how it was served. `None` for a
    /// record that carries no step usage.
    pub fn of_event(event: &'a crate::billing::BillingEvent) -> Option<Self> {
        use crate::billing::BillingEvent;
        match event {
            BillingEvent::StepFinished {
                usage,
                fallback,
                usage_owned_by_attempt: false,
                ..
            } => Some(Self {
                route_model: fallback.route.as_ref().map(|route| &route.model),
                served_model: fallback.served_model.as_deref(),
                usage: *usage,
                iterations: fallback.usage_iterations.as_deref(),
            }),
            BillingEvent::StepRefused {
                usage,
                served_model,
                usage_iterations,
                ..
            } => Some(Self {
                route_model: None,
                served_model: served_model.as_deref(),
                usage: *usage,
                iterations: usage_iterations.as_deref(),
            }),
            BillingEvent::StoppedAttempt {
                usage,
                routed_model,
                ..
            } => Some(Self {
                route_model: routed_model.as_ref(),
                served_model: None,
                usage: *usage,
                iterations: None,
            }),
            _ => None,
        }
    }

    /// The model this step's usage is reported and billed under, as
    /// `(provider, model, variant)`: the client-side fallback model for a step routed there,
    /// the model a server-side fallback served the response with, or else the episode's model
    /// and variant. The variant is dropped in the first two cases, because the caller's variant
    /// is not what the other model ran.
    pub fn model(
        &self,
        episode_model: &'a ModelHandle,
        episode_variant: Option<&'a str>,
    ) -> (&'a str, &'a str, Option<&'a str>) {
        match (self.route_model, self.served_model) {
            (_, Some(served)) => (episode_model.provider_module_id.as_str(), served, None),
            (Some(model), None) => (
                model.provider_module_id.as_str(),
                model.model_id.as_str(),
                None,
            ),
            (None, None) => (
                episode_model.provider_module_id.as_str(),
                episode_model.model_id.as_str(),
                episode_variant,
            ),
        }
    }

    /// This step's usage entries, with the identity of each serving model. The episode
    /// variant applies only to an ordinary single-model response: the provider controls the
    /// models and settings used in a server-side iteration split.
    pub fn usage_by_model(
        &self,
        episode_model: &'a ModelHandle,
        episode_variant: Option<&'a str>,
    ) -> Vec<(&'a str, &'a str, Option<&'a str>, broca_protocol::Usage)> {
        let (provider, model, variant) = self.model(episode_model, episode_variant);
        broca_protocol::usage::model_usage(model, self.usage, self.iterations)
            .into_iter()
            .map(|(model, usage)| {
                (
                    provider,
                    model,
                    if self.iterations.is_some() {
                        None
                    } else {
                        variant
                    },
                    usage,
                )
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_client_table_routes_each_category_in_the_reference_order() {
        for fable in ["claude-fable-5", "claude-fable-5-1", "claude-fable-5-2"] {
            assert_eq!(
                client_fallback_routes(fable),
                Some(
                    &[
                        ("bio", &["claude-opus-5", "claude-opus-4-8"][..]),
                        ("cyber", &["claude-opus-4-8", "claude-opus-5"][..]),
                    ][..]
                ),
                "{fable}"
            );
        }
        let opus_5_6: &[(&str, &[&str])] = &[
            ("bio", &["claude-opus-5", "claude-opus-4-8"]),
            ("cyber", &["claude-opus-4-8", "claude-opus-5"]),
            ("cryptanalysis", &["claude-opus-5-5"]),
            ("frontier_llm", &["claude-opus-5-5"]),
        ];
        assert_eq!(client_fallback_routes("claude-opus-5-6"), Some(opus_5_6));
        let sonnet_5_6: &[(&str, &[&str])] = &[
            ("bio", &["claude-sonnet-5-5"]),
            ("cryptanalysis", &["claude-sonnet-5-5"]),
        ];
        assert_eq!(
            client_fallback_routes("claude-sonnet-5-6"),
            Some(sonnet_5_6)
        );
        let opus_5_5: &[(&str, &[&str])] = &[
            ("bio", &["claude-opus-4-8", "claude-opus-5"]),
            ("cyber", &["claude-opus-4-8", "claude-opus-5"]),
            ("cryptanalysis", &["claude-opus-5"]),
            ("frontier_llm", &["claude-opus-5"]),
        ];
        assert_eq!(client_fallback_routes("claude-opus-5-5"), Some(opus_5_5));
        let opus_5: &[(&str, &[&str])] = &[
            ("bio", &["claude-opus-4-8"]),
            ("cyber", &["claude-opus-4-8"]),
        ];
        assert_eq!(client_fallback_routes("claude-opus-5"), Some(opus_5));
        for other in ["claude-opus-4-8", "claude-sonnet-5-5", "claude-haiku-5-5"] {
            assert_eq!(client_fallback_routes(other), None, "{other}");
        }
    }

    fn source() -> ModelHandle {
        ModelHandle::new("anthropic", "claude-opus-5-5")
    }

    fn fallback() -> ModelHandle {
        ModelHandle::new("anthropic", "claude-opus-4-8")
    }

    fn refuse(previous: Option<&RefusalFallbackSchedule>) -> RefusalFallbackSchedule {
        on_source_refusal(previous, &source(), &fallback(), Some(1_000))
    }

    fn commit(
        schedule: &RefusalFallbackSchedule,
        route: StepRoute,
        refused: bool,
        served: bool,
    ) -> RefusalFallbackSchedule {
        on_step_committed(
            Some(schedule),
            CommittedStep {
                route,
                refused,
                served_by_server_side_fallback: served,
            },
            Some(2_000),
        )
        .unwrap()
    }

    /// Run a whole round on the fallback, then `clean` clean source responses.
    fn finish_round(mut schedule: RefusalFallbackSchedule, clean: u32) -> RefusalFallbackSchedule {
        while let RefusalFallbackPhase::Fallback { .. } = schedule.phase {
            assert_eq!(route(Some(&schedule), true), StepRoute::Fallback);
            schedule = commit(&schedule, StepRoute::Fallback, false, false);
        }
        for _ in 0..clean {
            assert_eq!(route(Some(&schedule), true), StepRoute::Source);
            schedule = commit(&schedule, StepRoute::Source, false, false);
        }
        schedule
    }

    fn remaining(schedule: &RefusalFallbackSchedule) -> u32 {
        match schedule.phase {
            RefusalFallbackPhase::Fallback { remaining } => remaining,
            RefusalFallbackPhase::Probe { .. } => panic!("expected a round: {schedule:?}"),
        }
    }

    #[test]
    fn a_first_refusal_arms_a_round_of_ten() {
        let schedule = refuse(None);
        assert_eq!(
            schedule.phase,
            RefusalFallbackPhase::Fallback { remaining: 10 }
        );
        assert_eq!(schedule.re_refusals, 0);
        assert_eq!(
            (schedule.source.clone(), schedule.fallback.clone()),
            (source(), fallback())
        );
        assert_eq!(schedule.updated_at_ms, Some(1_000));
    }

    #[test]
    fn refusals_during_probes_double_the_round_up_to_forty() {
        let mut schedule = refuse(None);
        let mut rounds = vec![remaining(&schedule)];
        for _ in 0..3 {
            // Fewer than ten clean source responses before the next refusal.
            schedule = refuse(Some(&finish_round(schedule, 3)));
            rounds.push(remaining(&schedule));
        }
        assert_eq!(rounds, [10, 20, 40, 40]);
        assert_eq!(schedule.re_refusals, MAX_DOUBLINGS);
    }

    #[test]
    fn a_round_ends_after_exactly_its_count_of_fallback_responses() {
        let mut schedule = refuse(None);
        for left in (1..10).rev() {
            schedule = commit(&schedule, StepRoute::Fallback, false, false);
            assert_eq!(
                schedule.phase,
                RefusalFallbackPhase::Fallback { remaining: left }
            );
        }
        schedule = commit(&schedule, StepRoute::Fallback, false, false);
        assert_eq!(schedule.phase, RefusalFallbackPhase::Probe { clean: 0 });
        assert_eq!(route(Some(&schedule), true), StepRoute::Source);
    }

    #[test]
    fn ten_clean_source_responses_reset_the_next_round_to_ten() {
        let doubled = refuse(Some(&finish_round(refuse(None), 0)));
        assert_eq!(remaining(&doubled), 20);
        let probed = finish_round(doubled, 15);
        assert_eq!(
            probed.phase,
            RefusalFallbackPhase::Probe {
                clean: CLEAN_TO_RESET
            }
        );
        let next = refuse(Some(&probed));
        assert_eq!(remaining(&next), 10);
        assert_eq!(next.re_refusals, 0);
        // Nine are not enough.
        let nine = finish_round(refuse(Some(&finish_round(refuse(None), 0))), 9);
        assert_eq!(remaining(&refuse(Some(&nine))), 40);
    }

    #[test]
    fn a_source_response_served_by_a_server_side_fallback_breaks_the_streak() {
        let mut schedule = finish_round(refuse(None), 9);
        assert_eq!(schedule.phase, RefusalFallbackPhase::Probe { clean: 9 });
        schedule = commit(&schedule, StepRoute::Source, false, true);
        assert_eq!(schedule.phase, RefusalFallbackPhase::Probe { clean: 0 });
        assert_eq!(remaining(&refuse(Some(&schedule))), 20);
    }

    #[test]
    fn a_refusal_on_the_fallback_neither_counts_nor_chains() {
        let schedule = commit(&refuse(None), StepRoute::Fallback, false, false);
        let refused = commit(&schedule, StepRoute::Fallback, true, false);
        assert_eq!(refused.phase, schedule.phase);
        assert_eq!(refused.fallback, fallback());
        assert_eq!(refused.re_refusals, schedule.re_refusals);
        assert_eq!(route(Some(&refused), true), StepRoute::Fallback);
    }

    #[test]
    fn a_committed_source_refusal_during_a_probe_is_not_clean() {
        let schedule = finish_round(refuse(None), 4);
        let refused = commit(&schedule, StepRoute::Source, true, false);
        assert_eq!(refused.phase, RefusalFallbackPhase::Probe { clean: 4 });
    }

    /// A schedule armed the way this build arms one writes no member it didn't write before, and
    /// the round's category, idle clock and kept prefix round-trip when set.
    #[test]
    fn round_members_are_omitted_when_unset_and_round_trip_when_set() {
        let schedule = refuse(None);
        assert_eq!(
            serde_json::to_value(&schedule).unwrap(),
            serde_json::json!({
                "source": source(),
                "fallback": fallback(),
                "phase": {"kind": "fallback", "remaining": 10},
                "re_refusals": 0,
                "updated_at_ms": 1_000,
            })
        );
        let mut round = schedule;
        round.category = Some("bio".into());
        round.deferred = true;
        round.idle_ttl_ms = Some(3_600_000);
        round.idle_since_ms = Some(1_000);
        round.kept_prefix_messages = Some(4);
        let json = serde_json::to_value(&round).unwrap();
        assert_eq!(json["category"], "bio");
        assert_eq!(json["deferred"], true);
        assert_eq!(
            serde_json::from_value::<RefusalFallbackSchedule>(json).unwrap(),
            round
        );
        // A committed step keeps the round's members as they were.
        assert_eq!(
            commit(&round, StepRoute::Fallback, false, false).category,
            round.category
        );
    }

    #[test]
    fn no_schedule_stays_none_and_routes_to_the_source() {
        let step = CommittedStep {
            route: StepRoute::Source,
            refused: false,
            served_by_server_side_fallback: false,
        };
        assert_eq!(on_step_committed(None, step, Some(5)), None);
        assert_eq!(route(None, true), StepRoute::Source);
        // An ineligible run never routes to the fallback, whatever the schedule says.
        assert_eq!(route(Some(&refuse(None)), false), StepRoute::Source);
    }

    #[test]
    fn a_model_change_or_a_day_idle_clears_the_schedule_at_admission() {
        let schedule = refuse(None);
        let other = ModelHandle::new("anthropic", "claude-fable-5-1");
        assert_eq!(
            on_episode_admitted(Some(schedule.clone()), &other, Some(1_001)),
            None
        );
        assert_eq!(
            on_episode_admitted(
                Some(schedule.clone()),
                &source(),
                Some(1_000 + IDLE_EXPIRY_MS)
            ),
            Some(schedule.clone())
        );
        assert_eq!(
            on_episode_admitted(
                Some(schedule.clone()),
                &source(),
                Some(1_000 + IDLE_EXPIRY_MS + 1)
            ),
            None
        );
        // Without a time on either side the age is unknown, and the schedule is kept.
        assert_eq!(
            on_episode_admitted(Some(schedule.clone()), &source(), None),
            Some(schedule.clone())
        );
        let mut untimed = schedule;
        untimed.updated_at_ms = None;
        assert_eq!(
            on_episode_admitted(Some(untimed.clone()), &source(), Some(u64::MAX)),
            Some(untimed)
        );
    }
}

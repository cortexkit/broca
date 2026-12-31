//! Session conditions are independent of one-step refusal fallbacks. A fallback
//! resend must not make the provider edit the session for a different model.

use cortexkit_role_compaction::{
    notice::Conditions,
    ride::RideCause,
    setup::{Limits, ModelRef, PageLimits, SetupRequest},
};

/// Evidence of the last accepted send, recovered from durable request facts.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SendContext {
    pub model: ModelRef,
    /// None means the host has no account identity to compare, not an account switch.
    pub account: Option<String>,
    pub surface: String,
    /// The thinking the request sends, where the family has a thinking mode apart from its
    /// effort (Anthropic's `thinking` object): any change of it loses the cache, so it always
    /// rides `effort_change`. `None` on families whose effort is their only reasoning setting.
    pub thinking: Option<String>,
    /// The run's frozen `capability.effort_change_cache`: its request sends an effort change
    /// from the run before in a form that keeps the cached prefix (llm-runner §9.3.6).
    pub effort_keeps_cache: bool,
}

/// A default priority has no name on the compaction wire. Earlier requests can
/// spell it as a logical level or as the older provider parameter.
pub(super) fn non_default_tier(tier: Option<&str>) -> Option<&str> {
    tier.filter(|value| !matches!(*value, "standard" | "default"))
}

/// Compare the priorities sent in the requests, not what the caller asked for
/// or what the provider reported serving. A priority change can coincide with
/// a change of model or effort.
pub(crate) fn selection_changes(
    previous: &SendContext,
    current: &SendContext,
) -> impl Iterator<Item = RideCause> {
    let model_or_effort = if previous.model.provider != current.model.provider
        || previous.model.model != current.model.model
    {
        Some(RideCause::ModelChange)
    } else if previous.thinking != current.thinking
        || (previous.model.variant != current.model.variant && !current.effort_keeps_cache)
    {
        Some(RideCause::EffortChange)
    } else {
        None
    };
    let tier_changed = non_default_tier(previous.model.service_tier.as_deref())
        != non_default_tier(current.model.service_tier.as_deref());
    model_or_effort
        .into_iter()
        .chain(tier_changed.then_some(RideCause::TierChange))
}

/// Every applicable cause, without precedence suppressing a simultaneous cause.
/// The caller supplies the session's model, never a one-step fallback model.
pub fn ride_causes(
    previous: Option<&SendContext>,
    current: &SendContext,
    cache_expired: bool,
    chain_reset: bool,
    request_tokens: u64,
    conditions: &Conditions,
) -> Vec<RideCause> {
    let mut causes = Vec::new();
    if cache_expired {
        causes.push(RideCause::CacheExpired);
    }
    if chain_reset {
        causes.push(RideCause::ChainReset);
    }
    if let Some(previous) = previous {
        causes.extend(selection_changes(previous, current));
        if previous
            .account
            .as_ref()
            .zip(current.account.as_ref())
            .is_some_and(|(previous, current)| previous != current)
        {
            causes.push(RideCause::AccountChange);
        }
        if previous.surface != current.surface {
            causes.push(RideCause::SurfaceChange);
        }
    }
    if request_tokens > usable_window(conditions) {
        causes.push(RideCause::OverLimit);
    }
    causes
}

/// Whether the session's prompt cache has provably expired: the log records the last send that
/// reached the cache, that send asked the provider for a cache lifetime it honours (`ttl_ms`),
/// and that lifetime has run out since. A lifetime broca only estimates proves nothing. When broca
/// can't tell (no requested lifetime, or no send yet), the answer is `false`.
///
/// Before a step, broca may *ride*: call the session's compaction provider with the causes that
/// are about to change the request anyway. The `cache_expired` cause tells the provider that
/// rewriting history now costs nothing extra, so it publishes any view it has queued. Claiming it when unsure made every step
/// on routes without a cache clock look like a free rebuild, and each published view then cost a
/// resend of the whole conversation behind its first edit.
pub fn cache_proven_expired(ttl_ms: Option<u64>, last_send_ms: Option<u64>, now_ms: u64) -> bool {
    ttl_ms
        .zip(last_send_ms)
        .is_some_and(|(ttl, sent)| now_ms >= sent.saturating_add(ttl))
}

pub fn usable_window(conditions: &Conditions) -> u64 {
    conditions
        .context_window
        .saturating_sub(conditions.output_reserve)
}

/// Setup and notices describe the same frozen model, output reserve and rules.
/// `detects_cache_expired` says whether the session's requests ask for a cache lifetime that can
/// prove expiry (see `runtime::detects`).
pub fn setup_request(
    preset: &str,
    conditions: &Conditions,
    now: u64,
    detects_cache_expired: bool,
    after_page_entry_budget: usize,
) -> SetupRequest {
    // Broca hosts the session and creates sessions on their first session.send.
    // Leave child_harness absent so provider children inherit the session's harness
    // (compaction contract W5.1, CONTRACT.md:520).
    let mut setup = SetupRequest::new(
        preset,
        conditions.model.clone(),
        conditions.context_window,
        conditions.output_reserve,
        conditions.rules.clone(),
        super::runtime::detects(detects_cache_expired),
        now,
    );
    setup.accepts_images = conditions.accepts_images;
    // The runtime leaves the floor out for a provider that doesn't declare it reads one.
    setup.signed_floor = conditions.signed_floor.clone();
    setup.statement_seq = conditions.statement_seq;
    // Asks the provider for a view's anchor (`built_through`, `new_signed`; W5.1). Broca seals
    // both into the view checksum it checks (`received.rs`), stores them with the view, and plans
    // every view through the view library, which strips a signed part newer than the anchor
    // when `new_signed` allows it instead of refusing the view. This one constructor covers
    // live and serving Setup.
    setup.view_anchor = Some(true);
    // Keep providers' `after` reads on the cheap path, with one entry left for look-ahead.
    let max_entries = (after_page_entry_budget - 1) as u64;
    setup.limits = Some(Limits::new().with_page(PageLimits::new().with_max_entries(max_entries)));
    setup
}

/// The rules for a run that froze no preserved-reasoning fact: the view library's defaults for
/// the model, which broca doesn't override.
pub fn conditions(
    model: ModelRef,
    context_window: u64,
    output_reserve: u64,
    chained: bool,
) -> Conditions {
    conditions_with_fact(model, context_window, output_reserve, chained, None)
}

/// [`conditions`] from the view library's `rules::for_model`. `preserved_reasoning` is what
/// [`reasoning_fact`] returns for the run: `None` keeps the library's default for the model.
pub fn conditions_with_fact(
    model: ModelRef,
    context_window: u64,
    output_reserve: u64,
    chained: bool,
    preserved_reasoning: Option<bool>,
) -> Conditions {
    let mut rules = cortexkit_compaction_view::rules::for_model(&model.model, preserved_reasoning);
    if chained {
        rules.history_edit_cost = cortexkit_role_compaction::rules::EditCost::FullResend;
    }
    Conditions::new(model, context_window, output_reserve, rules)
}

/// The preserved-reasoning fact to hand the view library's `rules::for_model` for a run that
/// froze `frozen_render_config`. When the run froze the catalog's fact, this is broca's own
/// decision (`crate::signed_floor::drops_reasoning_before_change`), not the catalog value: the
/// library binds every family on `true`, but broca drops reasoning only on the families it knows
/// how to drop on, and a view must declare exactly what broca's renderer does on the route. So
/// a view the provider plans drops the same reasoning broca's own cut does. A config that states
/// no `preserved_reasoning` gives `None`, the library's default for the model, so every run
/// admitted without the fact keeps the rules it had before.
pub fn reasoning_fact(frozen_render_config: &serde_json::Value) -> Option<bool> {
    crate::signed_floor::preserved_reasoning(frozen_render_config)
        .map(|_| crate::signed_floor::drops_reasoning_before_change(frozen_render_config))
}

/// Whether a compaction view on `model` treats signed reasoning as bound to the history before
/// it, for a run that froze `frozen_render_config`. A model the view library doesn't list as
/// bound starts binding when the catalog starts stating its preserved-reasoning fact, though
/// broca's own cut (`crate::signed_floor::drops_reasoning_before_change`) applies both before
/// and after.
pub fn binds_reasoning(model: &str, frozen_render_config: &serde_json::Value) -> bool {
    cortexkit_compaction_view::rules::for_model(model, reasoning_fact(frozen_render_config))
        .signed_parts
        != cortexkit_role_compaction::rules::SignedParts::None
}

/// The plan version broca records on each new compaction run. The view library can read a newer
/// version before broca records it, so a rollback by one release can still resume those runs.
pub const RECORDED_PLAN_VERSION: u32 = 5;

/// The plan version a run's views are checked and planned at, from the version the run
/// recorded. Runs recorded at 2, 3 or 4 all plan at 4, as broca planned them before plan
/// version 5 existed: at 4 an encrypted reasoning part (OpenAI Responses or ChatGPT) is never
/// bound to the history before it. A run recorded at 5 plans at 5, where under `bound` rules it
/// is. A run recorded at 6 plans at 6. Build it only from a version [`check_plan_version`]
/// accepted, or from none.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ViewPlanVersion(u32);

impl ViewPlanVersion {
    /// For a run that recorded `recorded`. A run that recorded none has no views, and plans its
    /// empty view as runs before plan version 5 did. A version newer than this build's is
    /// refused on resume ([`check_plan_version`]); anything else that checks a view for such a
    /// run checks it at the newest version this build plans.
    pub fn of_run(recorded: Option<u32>) -> Self {
        match recorded {
            Some(version) if version > 4 => {
                Self(version.min(cortexkit_compaction_view::PLAN_VERSION))
            }
            _ => Self(4),
        }
    }

    pub fn get(self) -> u32 {
        self.0
    }

    /// Transcript projections without a checked view place text delivered by the compaction
    /// provider after the tool output it accompanied. Older runs already used that placement,
    /// even though they still checked views at plan 4.
    pub(super) fn transcript(self) -> u32 {
        self.0.max(5)
    }

    /// Whether a part with `seal` is bound to the history before it under `bound` rules at this
    /// version: a signed part always, an encrypted one from plan version 5 on.
    pub fn binds(self, seal: &cortexkit_role_compaction::part::Seal) -> bool {
        use cortexkit_role_compaction::part::Seal;
        match seal {
            Seal::Signed => true,
            Seal::Encrypted => self.0 >= 5,
            _ => false,
        }
    }
}

/// A version change could change provider bytes on resume, even when the view
/// records themselves still decode. Refuse by the field's name before rendering.
///
/// A run recorded at 2, 3 or 4 checks and plans its views at 4 ([`ViewPlanVersion`]). The
/// cleaning rule for a stored reply is independent of the run's view plan.
pub fn check_plan_version(recorded: u32) -> Result<(), String> {
    let supported = cortexkit_compaction_view::PLAN_VERSION;
    if (2..=supported).contains(&recorded) {
        return Ok(());
    }
    Err(format!(
        "compaction_plan_version {recorded} cannot resume; supported from compaction plan version 2 through {supported}"
    ))
}

#[cfg(test)]
mod bound_signed_tests {
    use super::*;
    use cortexkit_role_compaction::rules::SignedParts;

    fn signed_parts(model: &str) -> SignedParts {
        conditions(ModelRef::new("anthropic", model), 200_000, 8_000, false)
            .rules
            .signed_parts
    }

    /// Fable 5.2 and Mythos 5.1 and 5.2 enforce the thinking prefix check on every account, so
    /// a compacting session on them declares its signed parts bound, on every route's id form.
    /// The pinned view library lists them itself.
    #[test]
    fn fable_5_2_and_mythos_declare_bound_signed_parts() {
        for model in [
            "claude-fable-5-2",
            "anthropic/claude-fable-5.2",
            "anthropic.claude-fable-5-2-v1:0",
            "claude-fable-5-2@20261109",
            "CLAUDE-FABLE-5-2",
            "claude-mythos-5-1",
            "claude-mythos-5-2",
        ] {
            assert_eq!(signed_parts(model), SignedParts::Bound, "{model}");
        }
    }

    /// The library's boundaries hold: a longer version, a bare major, another family's name
    /// inside a word, and models it decides are unbound.
    #[test]
    fn near_misses_and_listed_models_keep_the_librarys_answer() {
        for model in [
            "claude-fable-5-20",
            "claude-fable-5",
            "claude-notfable-5-2",
            "claude-mythos-5-3",
            "claude-opus-4-8",
        ] {
            assert_eq!(signed_parts(model), SignedParts::None, "{model}");
        }
        assert_eq!(signed_parts("claude-opus-5-5"), SignedParts::Bound);
    }
}

/// The views' rules follow the run's preserved-reasoning decision once the run froze the fact,
/// and stay the library's defaults for every run that didn't.
#[cfg(test)]
mod reasoning_decision_tests {
    use super::super::host::{conditions_of, view_floor, Frozen};
    use cortexkit_role_compaction::rules::SignedParts;
    use serde_json::{json, Value};

    const THROUGH: &str = "m12345678.2";

    fn conditions_under(provider: &str, model: &str, render: &Value) -> super::Conditions {
        let handle = broca_protocol::request::ModelHandle::new(provider, model);
        conditions_of(
            &Frozen {
                model: &handle,
                variant: None,
                service_tier: None,
                frozen_render_config: render,
                tools: &[],
                global_system: None,
                auth_selection: None,
                context_limit: Some(200_000),
                max_output_tokens: Some(8_000),
            },
            &[],
            false,
            None,
            Some(THROUGH),
            &|_| None,
            None,
        )
        .unwrap()
    }

    fn render(family: &str, version: u64, fact: Option<bool>) -> Value {
        let mut render = json!({"family_id": family, "renderer_version": version});
        if let Some(fact) = fact {
            render["preserved_reasoning"] = Value::Bool(fact);
        }
        render
    }

    /// Without the fact, every model keeps the rules and floor it had before: the library's
    /// defaults, with the floor stated only for a model the library binds.
    #[test]
    fn an_omitted_fact_keeps_todays_rules_for_every_model() {
        for (provider, model, family, version) in [
            ("anthropic", "claude-opus-5-5", "anthropic_messages", 4),
            ("anthropic", "claude-opus-5", "anthropic_messages", 4),
            ("anthropic", "claude-fable-5-2", "anthropic_messages", 4),
            ("anthropic", "claude-opus-4-8", "anthropic_messages", 3),
            ("openai", "gpt-6.2", "openai_responses", 6),
            ("chatgpt", "gpt-6.2", "openai_responses_chatgpt", 9),
            ("google", "gemini-3-pro", "gemini", 5),
            ("moonshot", "k3.1-pro", "openai_chat", 6),
        ] {
            let today =
                super::conditions(super::ModelRef::new(provider, model), 200_000, 8_000, false);
            let conditions = conditions_under(provider, model, &render(family, version, None));
            assert_eq!(conditions.rules, today.rules, "{model}");
            assert_eq!(
                conditions.signed_floor.is_some(),
                today.rules.signed_parts == SignedParts::Bound,
                "{model}"
            );
        }
    }

    /// A Responses or ChatGPT run that froze `true` declares its reasoning bound and states its
    /// floor, so a rebuilt view leaves out the reasoning the floor covers as broca's own cut
    /// does; one that froze `false` declares none and states no floor.
    #[test]
    fn a_bound_responses_run_states_its_floor_and_an_unbound_one_none() {
        for (provider, family, version) in [
            ("openai", "openai_responses", 6),
            ("chatgpt", "openai_responses_chatgpt", 9),
        ] {
            let bound = conditions_under(provider, "gpt-6.2", &render(family, version, Some(true)));
            assert_eq!(bound.rules.signed_parts, SignedParts::Bound, "{family}");
            assert_eq!(
                bound
                    .signed_floor
                    .as_ref()
                    .map(|floor| floor.through.as_str()),
                Some(THROUGH)
            );
            assert_eq!(
                view_floor(&bound),
                cortexkit_compaction_view::rules::Floor::through(THROUGH)
            );
            let unbound =
                conditions_under(provider, "gpt-6.2", &render(family, version, Some(false)));
            assert_eq!(unbound.rules.signed_parts, SignedParts::None, "{family}");
            assert!(unbound.signed_floor.is_none());
        }
    }

    /// `false` unbinds even a model the library lists as bound, and `true` on a family broca
    /// doesn't drop on binds nothing.
    #[test]
    fn the_fact_overrides_the_librarys_model_list() {
        let opus = conditions_under(
            "anthropic",
            "claude-opus-5-5",
            &render("anthropic_messages", 4, Some(false)),
        );
        assert_eq!(opus.rules.signed_parts, SignedParts::None);
        assert!(opus.signed_floor.is_none());
        let opus_5 = conditions_under(
            "anthropic",
            "claude-opus-5",
            &render("anthropic_messages", 4, Some(true)),
        );
        assert_eq!(opus_5.rules.signed_parts, SignedParts::Bound);
        for (family, version) in [("gemini", 5), ("openai_chat", 6)] {
            let conditions = conditions_under(
                "google",
                "gemini-3-pro",
                &render(family, version, Some(true)),
            );
            assert_eq!(conditions.rules.signed_parts, SignedParts::None, "{family}");
            assert!(conditions.signed_floor.is_none());
        }
    }
}

/// The recorded version can lag the newest version that can resume without changing its views.
#[cfg(test)]
mod plan_version_tests {
    use super::{check_plan_version, ViewPlanVersion, RECORDED_PLAN_VERSION};
    use cortexkit_role_compaction::part::Seal;

    #[test]
    fn new_runs_record_5_and_every_recorded_version_plans_at_its_binding() {
        assert_eq!(RECORDED_PLAN_VERSION, 5);
        assert_eq!(cortexkit_compaction_view::PLAN_VERSION, 6);
        for recorded in [2, 3, 4, 5, 6] {
            assert!(check_plan_version(recorded).is_ok(), "{recorded}");
        }
        for recorded in [None, Some(2), Some(3), Some(4)] {
            let version = ViewPlanVersion::of_run(recorded);
            assert_eq!(version.get(), 4, "{recorded:?}");
            assert!(version.binds(&Seal::Signed));
            assert!(!version.binds(&Seal::Encrypted));
        }
        for recorded in [5, 6] {
            let version = ViewPlanVersion::of_run(Some(recorded));
            assert_eq!(version.get(), recorded);
            assert!(version.binds(&Seal::Signed));
            assert!(version.binds(&Seal::Encrypted));
            assert!(!version.binds(&Seal::None));
        }
    }
}

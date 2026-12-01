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
        if previous.model.provider != current.model.provider
            || previous.model.model != current.model.model
        {
            causes.push(RideCause::ModelChange);
        } else if previous.thinking != current.thinking
            || (previous.model.variant != current.model.variant && !current.effort_keeps_cache)
        {
            // Same model, other effort or thinking (llm-runner §9.3.6). An effort change the
            // request sends in its cache-keeping form loses nothing, so it rides nothing; one it
            // can't, and any thinking change, tells the provider the cache is gone.
            causes.push(RideCause::EffortChange);
        }
        if previous.model.service_tier != current.model.service_tier {
            causes.push(RideCause::TierChange);
        }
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

/// The library, rather than host-local tables, owns the rule defaults.
pub fn conditions(
    model: ModelRef,
    context_window: u64,
    output_reserve: u64,
    chained: bool,
) -> Conditions {
    let mut rules = cortexkit_compaction_view::rules::defaults(&model.model);
    if chained {
        rules.history_edit_cost = cortexkit_role_compaction::rules::EditCost::FullResend;
    }
    Conditions::new(model, context_window, output_reserve, rules)
}

/// Sets `rules.signed_parts` from the reasoning decision of a run that froze
/// `frozen_render_config`: bound when broca leaves out reasoning from before the latest change,
/// none when it doesn't (`crate::signed_floor::drops_reasoning_before_change`). A view the
/// provider plans then drops the same reasoning broca's own cut does. A config that states no
/// `preserved_reasoning` keeps the library's default for the model, so every run admitted
/// without the fact keeps the rules it had before.
pub fn apply_reasoning_decision(
    rules: &mut cortexkit_role_compaction::rules::ProviderRules,
    frozen_render_config: &serde_json::Value,
) {
    use cortexkit_role_compaction::rules::SignedParts;
    if crate::signed_floor::preserved_reasoning(frozen_render_config).is_none() {
        return;
    }
    rules.signed_parts = if crate::signed_floor::drops_reasoning_before_change(frozen_render_config)
    {
        SignedParts::Bound
    } else {
        SignedParts::None
    };
}

/// A version change could change provider bytes on resume, even when the view
/// records themselves still decode. Refuse by the field's name before rendering.
///
/// Version 3 resumes under 4 unchanged: the two differ only in reply cleaning, and broca
/// cleans every reply as version 3 did until it freezes the cleaning per run.
pub fn check_plan_version(recorded: u32) -> Result<(), String> {
    let supported = cortexkit_compaction_view::PLAN_VERSION;
    if recorded == 2 || recorded == 3 || recorded == supported {
        return Ok(());
    }
    Err(format!(
        "compaction_plan_version {recorded} cannot resume; supported compaction plan version 2, 3 or version {supported}"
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

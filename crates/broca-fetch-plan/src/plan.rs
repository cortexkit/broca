//! The fetch plan a session's first `session.send` carries, read and checked before anything is
//! fetched.
//!
//! A plan names, by role, the providers whose tools, system text, compaction and step transforms
//! the session runs with, each with a preset and params passed to the provider verbatim, plus
//! the composition (every provider's model-facing tools and capability tags, and the
//! step-transform items) and that composition's digest.

use std::collections::{BTreeMap, BTreeSet};

use cortexkit_role_llm_runner::capabilities;
use cortexkit_role_step_transform_provider::{
    grant::{check_runner_takes_grants, plan_user_grants, UserGrant},
    subscription::{
        check_reduction, Hook, InvalidSubscriptionDetail, OnUnavailable, Op, Phase, Subscription,
    },
};
use serde_json::{Map, Value};
use sha2::{Digest, Sha256};

use crate::refusal::Refusal;

/// The provider of the session's required persona or worker-role system text, under either of
/// its ids ([`broca_protocol::same_module`]: plans name `prefrontal-core` until its rename and
/// `prefrontal` after). Its system-text item may never be optional, regardless of the role
/// preset.
pub const PERSONA_PROVIDER: &str = "prefrontal-core";

/// The hook groups of the runner contract that this runner serves and that change which plans it
/// takes. A plan that needs another one is refused, because its hooks would run by rules this runner
/// doesn't keep.
const HOOK_GROUPS: &[&str] = &[
    capabilities::HOOK_STRUCTURED,
    capabilities::PRE_USER_REPLACE,
];

/// `session.send` members a send carrying a plan must not carry: the plan replaces them.
pub const MEMBERS_REPLACED_BY_PLAN: &[&str] = &["tools", "system", "context_management"];

/// One plan item: a provider, an optional named preset, and verbatim provider params.
#[derive(Debug, Clone, PartialEq)]
pub struct Item {
    pub provider: String,
    pub preset: Option<String>,
    pub params: Map<String, Value>,
    /// Tool and non-persona system-text items may be optional.
    pub optional: bool,
    /// The item opts into output references (llm-runner §9.13): its provider's tools have
    /// their declared reference slots scanned. Only a runner serving the group accepts the
    /// member at all ([`OutputRefsSupport`]); absent means false.
    pub output_refs: bool,
    /// On a system-text item, the rendering facts its composer froze with the plan
    /// (llm-runner `plan_facts`): the model, the harness and its declared host facts, the
    /// served tools and the senders that may start a turn. The fetch sends them unchanged,
    /// and only to a provider whose manifest declares `system-text-facts/v1`. Never read on
    /// other items.
    pub facts: Option<cortexkit_role_tool_provider::SystemTextFacts>,
}

/// A step-transform item: an [`Item`] and the hook subscriptions frozen into the plan.
#[derive(Debug, Clone, PartialEq)]
pub struct StepItem {
    pub item: Item,
    pub subscriptions: Vec<Subscription>,
}

/// One tool of a provider's composition entry.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ComposedTool {
    pub name: String,
    pub capabilities: Vec<String>,
}

/// A checked plan.
#[derive(Debug, Clone, PartialEq)]
pub struct Plan {
    /// The plan as JSON text, from the value it arrived as.
    pub text: String,
    /// SHA-256, as 64 lowercase hex characters, of the plan's RFC 8785 (JCS) bytes.
    pub identity: String,
    pub tool_items: Vec<Item>,
    pub routes: BTreeMap<String, (usize, cortexkit_role_llm_runner::tool_routes::ToolRoutes)>,
    pub system_text_items: Vec<Item>,
    pub compaction_item: Option<Item>,
    pub step_items: Vec<StepItem>,
    /// What the user allows a provider to replace on a hook.
    pub user_grants: Vec<UserGrant>,
    /// The composition exactly as received, carried to every provider verbatim.
    pub composition: Map<String, Value>,
    pub composition_digest: String,
    /// Each provider's composed tools, by provider id.
    pub composed: BTreeMap<String, Vec<ComposedTool>>,
    /// Whether the session's runs show runner tags (`§N§ `) to the model on user and
    /// tool-result text. The plan's optional `render_tags` boolean; absent means off. Each run
    /// freezes it at admission.
    pub render_tags: bool,
    /// The modules other than the session's owner that may send into it (see [`plan_senders`]).
    pub senders: Vec<PlanSender>,
    /// The session's cache policy (llm-runner `cache_policy`), which each run takes from the plan
    /// it starts under (see [`plan_cache`]). `None` leaves the lifetime to broca, with no warming.
    pub cache: Option<cortexkit_role_llm_runner::cache::Cache>,
}

pub use cortexkit_role_llm_runner::delivery_order::{
    PlanSender, Slot as SlotType, Template as PlanTemplate, PLAN_SENDERS as SENDERS_MEMBER,
};

/// The tool-provider preset that asks a provider to confine a session's tool calls (a worker's
/// checkout fence, its remote runner). Providers key that confinement on the route's scope, so a
/// run whose plan asks for this preset must never run unscoped: its tools would run under head
/// defaults instead.
pub const CONFINED_TOOL_PRESET: &str = "worker";

/// Whether a plan, as JSON, asks for [`CONFINED_TOOL_PRESET`] on any tool item.
pub fn names_confined_preset(plan: &Value) -> bool {
    plan.get("tool_items")
        .and_then(Value::as_array)
        .is_some_and(|items| {
            items.iter().any(|item| {
                item.get("preset").and_then(Value::as_str) == Some(CONFINED_TOOL_PRESET)
            })
        })
}

/// Decode the published sender and template shapes, including their closed-member checks.
pub fn plan_senders(plan: &Map<String, Value>) -> Result<Vec<PlanSender>, Refusal> {
    cortexkit_role_llm_runner::delivery_order::plan_senders(plan).map_err(Refusal::invalid)
}

/// Hex SHA-256 of `bytes`.
pub fn sha256_hex(bytes: &[u8]) -> String {
    Sha256::digest(bytes)
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

/// The identity of a plan: SHA-256 of its RFC 8785 bytes, as 64 lowercase hex characters.
pub fn plan_identity(plan: &Value) -> Result<String, Refusal> {
    let bytes = serde_jcs::to_vec(plan).map_err(|_| Refusal::invalid("plan"))?;
    Ok(sha256_hex(&bytes))
}

/// Check the plan a later send carries against the one the session froze: the identical plan
/// is accepted and changes nothing; any other plan, or any plan on a session admitted without
/// one (`frozen` is `None`), is refused `plan_drift` naming both identities.
pub fn check_later_plan(frozen: Option<&str>, sent: &str) -> Result<(), Refusal> {
    if frozen == Some(sent) {
        return Ok(());
    }
    Err(Refusal::PlanDrift {
        frozen: frozen.map(str::to_owned),
        sent: sent.to_owned(),
    })
}

/// Refuse a send that carries a plan beside a member the plan replaces, naming the member.
/// A plan item's `output_refs` member is refused as on a runner without the `output_refs` group.
pub fn check_send_members(params: &Map<String, Value>) -> Result<(), Refusal> {
    check_send_members_with(params, OutputRefsSupport::Unsupported)
}

/// [`check_send_members`] on a runner whose `output_refs` support is `output_refs`: with
/// [`OutputRefsSupport::Supported`] a plan item may carry a boolean `output_refs` member.
pub fn check_send_members_with(
    params: &Map<String, Value>,
    output_refs: OutputRefsSupport,
) -> Result<(), Refusal> {
    if let Some(plan) = params.get("plan") {
        check_output_refs(plan, output_refs)?;
    }
    match MEMBERS_REPLACED_BY_PLAN
        .iter()
        .find(|member| params.get(**member).is_some_and(|value| !value.is_null()))
    {
        Some(member) => Err(Refusal::invalid(*member)),
        None => Ok(()),
    }
}

/// Whether the runner serves llm-runner's `output_refs` group (§9.13), which decides what a plan
/// item's `output_refs` member means. It must be `Supported` exactly when `role.describe`
/// declares the group: a runner without the group refuses the member, even `false`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OutputRefsSupport {
    Unsupported,
    Supported,
}

/// Check every plan item's `output_refs` member before anything else in the plan. Without the
/// group any member is refused, even `false`; with it, a present member must be a boolean (absent
/// means false). Either refusal names `plan.items[].output_refs`.
pub fn check_output_refs(plan: &Value, support: OutputRefsSupport) -> Result<(), Refusal> {
    if support == OutputRefsSupport::Unsupported {
        return check_unsupported_output_refs(plan);
    }
    let lists = [
        "items",
        "tool_items",
        "system_text_items",
        "step_transform_items",
    ]
    .into_iter()
    .filter_map(|name| plan.get(name).and_then(Value::as_array))
    .flatten();
    let compaction = plan.get("compaction_item").into_iter();
    let malformed = lists.chain(compaction).any(|item| {
        item.get("output_refs")
            .is_some_and(|member| !member.is_boolean())
    });
    if malformed {
        return Err(Refusal::invalid("plan.items[].output_refs"));
    }
    Ok(())
}

fn check_unsupported_output_refs(plan: &Value) -> Result<(), Refusal> {
    // An unsupported plan member is not an ignored opt-out, even when its flag is false.
    // Check it before plan overrides or provider parsing can obscure the offending member.
    let in_lists = [
        "items",
        "tool_items",
        "system_text_items",
        "step_transform_items",
    ]
    .into_iter()
    .filter_map(|name| plan.get(name).and_then(Value::as_array))
    .flatten()
    .any(|item| {
        item.as_object()
            .is_some_and(|item| item.contains_key("output_refs"))
    });
    let in_compaction = plan
        .get("compaction_item")
        .and_then(Value::as_object)
        .is_some_and(|item| item.contains_key("output_refs"));
    if in_lists || in_compaction {
        return Err(Refusal::invalid("plan.items[].output_refs"));
    }
    Ok(())
}

fn string_member(object: &Map<String, Value>, key: &str, at: &str) -> Result<String, Refusal> {
    object
        .get(key)
        .and_then(Value::as_str)
        .map(str::to_owned)
        .ok_or_else(|| Refusal::invalid(format!("{at}.{key}")))
}

/// Read one item at `at` (for example `plan.tool_items[0]`). `may_be_optional` is true only
/// for tool and system-text items, which may carry `optional: true`; no item may carry `false`.
fn item(value: &Value, at: &str, may_be_optional: bool) -> Result<Item, Refusal> {
    let object = value.as_object().ok_or_else(|| Refusal::invalid(at))?;
    let provider = string_member(object, "provider", at)?;
    let preset = object
        .get("preset")
        .map(|_| string_member(object, "preset", at))
        .transpose()?;
    if preset.as_ref().is_some_and(|preset| {
        preset.is_empty()
            || preset.len() > 64
            || !preset.bytes().all(|byte| {
                byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'_' || byte == b'-'
            })
    }) {
        return Err(Refusal::invalid(format!("{at}.preset")));
    }
    let params = object
        .get("params")
        .and_then(Value::as_object)
        .cloned()
        .ok_or_else(|| Refusal::invalid(format!("{at}.params")))?;
    let optional = match object.get("optional") {
        None => false,
        Some(Value::Bool(true)) if may_be_optional => true,
        Some(_) => return Err(Refusal::invalid(format!("{at}.optional"))),
    };
    Ok(Item {
        provider,
        preset,
        params,
        optional,
        output_refs: object.get("output_refs") == Some(&Value::Bool(true)),
        facts: None,
    })
}

/// Read each system-text item's `facts` (llm-runner `plan_facts`) into `items`, refusing a
/// malformed one by its field before anything is fetched or written. The facts decode
/// strictly: a list out of byte order, a duplicate or an unknown member is refused, never
/// repaired, so the provider receives exactly the composer's canonical bytes.
fn read_system_text_facts(plan: &Map<String, Value>, items: &mut [Item]) -> Result<(), Refusal> {
    let values = plan
        .get("system_text_items")
        .and_then(Value::as_array)
        .into_iter()
        .flatten();
    for (index, (value, item)) in values.zip(items.iter_mut()).enumerate() {
        if let Some(facts) = value.get("facts") {
            item.facts =
                Some(serde_json::from_value(facts.clone()).map_err(|_| {
                    Refusal::invalid(format!("plan.system_text_items[{index}].facts"))
                })?);
        }
    }
    Ok(())
}

/// New compaction sessions need an explicit provider preset. Keep this separate
/// from decoding frozen legacy plans, whose optional selector remains replayable.
pub fn require_compaction_preset(plan: &Plan) -> Result<(), Refusal> {
    if plan
        .compaction_item
        .as_ref()
        .is_some_and(|item| item.preset.is_none())
    {
        return Err(Refusal::invalid("plan.compaction_item.preset"));
    }
    Ok(())
}

pub(crate) fn items(
    plan: &Map<String, Value>,
    list: &str,
    may_be_optional: bool,
) -> Result<Vec<Item>, Refusal> {
    let at = format!("plan.{list}");
    let values = plan
        .get(list)
        .and_then(Value::as_array)
        .ok_or_else(|| Refusal::invalid(&at))?;
    values
        .iter()
        .enumerate()
        .map(|(index, value)| item(value, &format!("{at}[{index}]"), may_be_optional))
        .collect()
}

/// Refuse a role list that names one provider twice, naming the list.
fn unique_providers<'a>(
    list: &str,
    providers: impl Iterator<Item = &'a str>,
) -> Result<(), Refusal> {
    let mut seen = BTreeSet::new();
    for provider in providers {
        if !seen.insert(provider) {
            return Err(Refusal::invalid(format!("plan.{list}")));
        }
    }
    Ok(())
}

/// Strictly ascending bytewise: sorted with no repeats.
fn strictly_ascending<'a>(values: impl Iterator<Item = &'a str>) -> bool {
    let values: Vec<&str> = values.collect();
    values.windows(2).all(|pair| pair[0] < pair[1])
}

/// Read the composition's provider entries, refusing any that is not in canonical order (sorted
/// bytewise by provider id, each provider's tools by name and each tool's capabilities, none
/// repeated).
fn composed(
    composition: &Map<String, Value>,
) -> Result<BTreeMap<String, Vec<ComposedTool>>, Refusal> {
    let refuse = || Refusal::invalid("plan.composition");
    let providers = composition
        .get("providers")
        .and_then(Value::as_array)
        .ok_or_else(refuse)?;
    let mut order = Vec::new();
    let mut composed = BTreeMap::new();
    for entry in providers {
        let entry = entry.as_object().ok_or_else(refuse)?;
        let provider = entry
            .get("provider")
            .and_then(Value::as_str)
            .ok_or_else(refuse)?;
        let tools = entry
            .get("tools")
            .and_then(Value::as_array)
            .ok_or_else(refuse)?;
        let mut composed_tools = Vec::with_capacity(tools.len());
        for tool in tools {
            let tool = tool.as_object().ok_or_else(refuse)?;
            let name = tool
                .get("name")
                .and_then(Value::as_str)
                .ok_or_else(refuse)?;
            let capabilities: Vec<String> = tool
                .get("capabilities")
                .and_then(Value::as_array)
                .ok_or_else(refuse)?
                .iter()
                .map(|tag| tag.as_str().map(str::to_owned).ok_or_else(refuse))
                .collect::<Result<_, _>>()?;
            if !strictly_ascending(capabilities.iter().map(String::as_str)) {
                return Err(refuse());
            }
            composed_tools.push(ComposedTool {
                name: name.to_owned(),
                capabilities,
            });
        }
        if !strictly_ascending(composed_tools.iter().map(|tool| tool.name.as_str())) {
            return Err(refuse());
        }
        order.push(provider.to_owned());
        composed.insert(provider.to_owned(), composed_tools);
    }
    if !strictly_ascending(order.iter().map(String::as_str)) {
        return Err(refuse());
    }
    Ok(composed)
}

/// Whether the runner release can serve the compaction writer surface.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CompactionSupport {
    Unsupported,
    Supported,
}

pub use broca_protocol::FORK_ANSWER_SERVED;

pub const CALL_YIELD_GROUPS: &[&str] = &[
    cortexkit_role_llm_runner::capabilities::CALL_YIELD,
    cortexkit_role_llm_runner::capabilities::NOTICE_YIELD,
];

/// Check a new plan's hand-back marks against its attested or recorded scope owner.
pub fn check_plan_call_yield(
    plan: &serde_json::Map<String, Value>,
    scope_owner: Option<&str>,
) -> Result<(), Refusal> {
    cortexkit_role_llm_runner::call_yield::check_plan_for_owner(
        plan,
        CALL_YIELD_GROUPS,
        scope_owner,
    )
    .map_err(Refusal::invalid)
}

/// Refuses a `fork_callers` member that is not a list of distinct non-empty strings, naming
/// `plan.fork_callers`, when `served`. Checked at admission and at refresh, before anything is
/// fetched or written.
pub fn check_fork_callers(
    plan: &serde_json::Map<String, Value>,
    served: bool,
) -> Result<(), &'static str> {
    let declared: &[&str] = if served {
        &[cortexkit_role_llm_runner::capabilities::FORK_ANSWER]
    } else {
        &[]
    };
    cortexkit_role_llm_runner::fork_answer::check_plan(plan, declared)
}

/// Read and check `plan`, the `plan` member of a send, before anything is fetched.
///
/// Refuses `invalid_params` naming the field for a malformed plan, and then
/// `{field: "plan.compaction_item"}` for a plan naming a compaction provider on a runner
/// without the writer surface. Malformed means a missing or mistyped
/// member, `optional` anywhere but on a tool or system-text item (or `false`, or on the persona item),
/// a provider named twice in one role list, a malformed or forbidden step subscription, a
/// composition whose digest is not the one stated, or a composition that is not in canonical
/// order, does not list exactly the plan's providers, or does not repeat the plan's
/// step-transform items and compaction provider.
pub fn parse_plan(plan: &Value, compaction: CompactionSupport) -> Result<Plan, Refusal> {
    parse_plan_with(plan, compaction, OutputRefsSupport::Unsupported)
}

/// The `role.describe` groups broca declares that decide whether a new plan may carry
/// `turn_end_word` (llm-runner §9.27). Broca declares the group, so admission checks only the
/// word's shape.
pub const TURN_END_WORD_GROUPS: &[&str] = &[cortexkit_role_llm_runner::capabilities::TURN_END_WORD];

const PLAN_DISPLAY_GROUPS: &[&str] = &[
    cortexkit_role_llm_runner::capabilities::ANSWER_CHECK,
    cortexkit_role_llm_runner::capabilities::TURN_END_WORD,
    cortexkit_role_llm_runner::capabilities::REPLY_METHOD,
];

/// [`parse_plan`] on a runner whose `output_refs` support is `output_refs`: with
/// [`OutputRefsSupport::Supported`], a
/// plan item may carry a boolean `output_refs` member.
pub fn parse_plan_with(
    plan: &Value,
    compaction: CompactionSupport,
    output_refs: OutputRefsSupport,
) -> Result<Plan, Refusal> {
    // The always-served group sits between the two switchable neighbors.
    let start = usize::from(!broca_protocol::answer_check_served());
    let end = PLAN_DISPLAY_GROUPS.len() - usize::from(!broca_protocol::REPLY_METHOD_SERVED);
    parse_new_plan(
        plan,
        compaction,
        output_refs,
        &PLAN_DISPLAY_GROUPS[start..end],
    )
}

/// [`parse_plan_with`] for a runner declaring `declared` groups. A plan carrying
/// `turn_end_word` is refused `invalid_params {field: "plan.turn_end_word"}` before any other
/// check when `declared` lacks the group, and so is a word of the wrong shape. Only incoming
/// plans are checked here: a stored plan was checked when it was admitted.
pub fn parse_new_plan(
    plan: &Value,
    compaction: CompactionSupport,
    output_refs: OutputRefsSupport,
    declared: &[&str],
) -> Result<Plan, Refusal> {
    if let Some(object) = plan.as_object() {
        cortexkit_role_llm_runner::turn_end_word::check_plan(object, declared)
            .map_err(Refusal::invalid)?;
        cortexkit_role_llm_runner::reply_method::check_plan(object, declared)
            .map_err(Refusal::invalid)?;
        cortexkit_role_llm_runner::answer_check::check_plan(object, declared)
            .map_err(Refusal::invalid)?;
    }
    parse_plan_supporting_routes(
        plan,
        compaction,
        output_refs,
        broca_protocol::tool_routes_served(),
        CacheSource::Admission,
    )
}

pub(crate) enum CacheSource {
    Admission,
    Stored,
}

pub(crate) fn parse_plan_supporting_routes(
    plan: &Value,
    compaction: CompactionSupport,
    output_refs: OutputRefsSupport,
    tool_routes: bool,
    cache_source: CacheSource,
) -> Result<Plan, Refusal> {
    if let Some(object) = plan.as_object() {
        cortexkit_role_llm_runner::sender_succession::check_plan(
            object,
            &[cortexkit_role_llm_runner::capabilities::SENDER_SUCCESSION],
        )
        .map_err(Refusal::invalid)?;
        check_fork_callers(object, FORK_ANSWER_SERVED).map_err(Refusal::invalid)?;
        // Re-reading an admitted plan only checks its marks. New plans also need the
        // scope owner check before fetching providers or storing the plan.
        cortexkit_role_llm_runner::call_yield::check_plan(object, CALL_YIELD_GROUPS)
            .map_err(Refusal::invalid)?;
    }
    cortexkit_role_llm_runner::upfront::check_plan(plan, false).map_err(Refusal::invalid)?;
    cortexkit_role_llm_runner::tool_routes::check_plan(plan, tool_routes)
        .map_err(Refusal::invalid)?;
    check_output_refs(plan, output_refs)?;
    let object = plan.as_object().ok_or_else(|| Refusal::invalid("plan"))?;
    let tool_items = items(object, "tool_items", true)?;
    let routes = object["tool_items"]
        .as_array()
        .into_iter()
        .flatten()
        .zip(&tool_items)
        .enumerate()
        .filter_map(|(index, (raw, item))| {
            let routes = serde_json::from_value(raw.get("routes")?.clone())
                .expect("the tool routes were checked above");
            Some((item.provider.clone(), (index, routes)))
        })
        .collect();
    let mut system_text_items = items(object, "system_text_items", true)?;
    read_system_text_facts(object, &mut system_text_items)?;
    if let Some((index, _)) = system_text_items.iter().enumerate().find(|(_, item)| {
        item.optional && broca_protocol::same_module(&item.provider, PERSONA_PROVIDER)
    }) {
        return Err(Refusal::invalid(format!(
            "plan.system_text_items[{index}].optional"
        )));
    }
    let render_tags = match object.get("render_tags") {
        None => false,
        Some(Value::Bool(render)) => *render,
        Some(_) => return Err(Refusal::invalid("plan.render_tags")),
    };
    let compaction_item = match object.get("compaction_item") {
        None => None,
        Some(value) => Some(item(value, "plan.compaction_item", false)?),
    };
    // Only the frozen compaction provider may replace the model's conversation on these hooks.
    let reduction_owner = compaction_item.as_ref().map(|item| item.provider.as_str());
    // Only the dedicated top-level field conveys user permission. Grant-shaped data in
    // params or composition is ordinary provider data, never an authorization source.
    let grants = plan_user_grants(object).map_err(|_| Refusal::invalid("plan.user_grants"))?;
    check_runner_takes_grants(&grants, HOOK_GROUPS).map_err(Refusal::invalid)?;
    let step_values = object
        .get("step_transform_items")
        .and_then(Value::as_array)
        .ok_or_else(|| Refusal::invalid("plan.step_transform_items"))?;
    let mut step_items = Vec::with_capacity(step_values.len());
    for (index, value) in step_values.iter().enumerate() {
        let at = format!("plan.step_transform_items[{index}]");
        let item = item(value, &at, false)?;
        let subscriptions: Vec<Subscription> = value
            .get("subscriptions")
            .and_then(Value::as_array)
            .ok_or_else(|| Refusal::invalid(format!("{at}.subscriptions")))?
            .iter()
            .enumerate()
            .map(|(position, subscription)| {
                serde_json::from_value(subscription.clone())
                    .map_err(|_| Refusal::invalid(format!("{at}.subscriptions[{position}]")))
            })
            .collect::<Result<_, _>>()?;
        for (position, subscription) in subscriptions.iter().enumerate() {
            if let Err(problem) = subscription.check().and_then(|()| {
                check_reduction(subscription, &item.provider, reduction_owner, &grants)
            }) {
                return Err(Refusal::InvalidParams {
                    detail: serde_json::to_value(InvalidSubscriptionDetail::new(
                        index, position, problem,
                    ))
                    .expect("a subscription detail is JSON"),
                });
            }
            let reads_data =
                subscription.reads_structured || subscription.ops.contains(&Op::ReplaceStructured);
            // A hook that only reads a message. One that only reads a tool's result is served, and
            // `pre_tool` answers by phase and never has operations.
            let only_reads = matches!(subscription.hook, Hook::PreUser | Hook::PostAssistant)
                && subscription.ops.is_empty();
            let unserved = |group| !HOOK_GROUPS.contains(&group);
            if (reads_data && unserved(capabilities::HOOK_STRUCTURED))
                || (only_reads && unserved(capabilities::PRE_USER_REPLACE))
            {
                return Err(Refusal::invalid(format!("{at}.subscriptions[{position}]")));
            }
        }
        step_items.push(StepItem {
            item,
            subscriptions,
        });
    }
    unique_providers("tool_items", tool_items.iter().map(|i| i.provider.as_str()))?;
    unique_providers(
        "system_text_items",
        system_text_items.iter().map(|i| i.provider.as_str()),
    )?;
    unique_providers(
        "step_transform_items",
        step_items.iter().map(|i| i.item.provider.as_str()),
    )?;

    let composition = object
        .get("composition")
        .and_then(Value::as_object)
        .cloned()
        .ok_or_else(|| Refusal::invalid("plan.composition"))?;
    let compaction_matches = match (composition.get("compaction"), compaction_item.as_ref()) {
        (None, None) => true,
        (Some(value), Some(item)) => {
            value.get("provider").and_then(Value::as_str) == Some(item.provider.as_str())
        }
        _ => false,
    };
    if !compaction_matches {
        return Err(Refusal::invalid("plan.composition.compaction"));
    }
    let stated = object
        .get("composition_digest")
        .and_then(Value::as_str)
        .ok_or_else(|| Refusal::invalid("plan.composition_digest"))?;
    let digest = cortexkit_role_tool_provider::catalog::composition_digest(&Value::Object(
        composition.clone(),
    ))
    .map_err(|_| Refusal::invalid("plan.composition"))?;
    if digest != stated {
        return Err(Refusal::invalid("plan.composition_digest"));
    }
    let composed = composed(&composition)?;
    let named: BTreeSet<&str> = tool_items
        .iter()
        .chain(&system_text_items)
        .chain(compaction_item.iter())
        .chain(step_items.iter().map(|step| &step.item))
        .map(|item| item.provider.as_str())
        .collect();
    if !named
        .iter()
        .copied()
        .eq(composed.keys().map(String::as_str))
    {
        return Err(Refusal::invalid("plan.composition"));
    }
    // The composition repeats the plan's step-transform items, frozen policy included. When
    // there are none it may omit the member or carry it empty; the digest already covers
    // whichever form the caller chose.
    let composed_steps = composition.get("step_transform_items");
    let steps_match = if step_values.is_empty() {
        composed_steps.is_none_or(|steps| steps.as_array().is_some_and(Vec::is_empty))
    } else {
        composed_steps == object.get("step_transform_items")
    };
    if !steps_match {
        return Err(Refusal::invalid("plan.composition"));
    }

    // A missing compaction preset is refused at admission of a new plan
    // (`require_compaction_preset`), not here: frozen legacy plans without one must keep
    // decoding when their sessions are read or resumed.
    // Reader releases can replay compaction records but cannot serve the writer surface.
    // Refuse before admission starts any provider fetch or declaration.
    if compaction == CompactionSupport::Unsupported && compaction_item.is_some() {
        return Err(Refusal::invalid("plan.compaction_item"));
    }

    let senders = plan_senders(object)?;
    let cache = read_plan_cache(object, cache_source)?;

    for (index, step) in step_items.iter().enumerate() {
        for (position, subscription) in step.subscriptions.iter().enumerate() {
            // Approval must fail closed: an unavailable hook cannot grant permission.
            if subscription.phase == Some(Phase::Approve)
                && subscription.on_unavailable == OnUnavailable::Pass
            {
                return Err(Refusal::InvalidParams {
                    detail: serde_json::json!({
                        "field": "plan.step_transform_items",
                        "item": index,
                        "subscription": position,
                        "problem": "approve_on_unavailable_pass",
                    }),
                });
            }
            if subscription.budget_ms > broca_protocol::STEP_TRANSFORM_HOOK_CAP {
                return Err(Refusal::InvalidParams {
                    detail: serde_json::json!({
                        "field": format!("plan.step_transform_items[{index}].subscriptions[{position}].budget_ms"),
                        "cap": broca_protocol::STEP_TRANSFORM_HOOK_CAP
                    }),
                });
            }
        }
    }

    Ok(Plan {
        text: serde_json::to_string(plan).expect("a JSON value serializes"),
        identity: plan_identity(plan)?,
        tool_items,
        routes,
        system_text_items,
        compaction_item,
        step_items,
        user_grants: grants,
        composition,
        composition_digest: digest,
        composed,
        render_tags,
        senders,
        cache,
    })
}

/// A plan's `cache` member: shape-checked by the contract's own rules, which name the field they
/// refuse, and its `hours.tz`, if any, checked against broca's bundled time-zone database.
pub fn plan_cache(
    plan: &Map<String, Value>,
) -> Result<Option<cortexkit_role_llm_runner::cache::Cache>, Refusal> {
    read_plan_cache(plan, CacheSource::Stored)
}

fn read_plan_cache(
    plan: &Map<String, Value>,
    source: CacheSource,
) -> Result<Option<cortexkit_role_llm_runner::cache::Cache>, Refusal> {
    let checked = cortexkit_role_llm_runner::cache::check_plan(plan);
    let checked = match source {
        CacheSource::Admission => admit_cache_mode(plan.get("cache"), "plan.cache", checked),
        CacheSource::Stored => checked,
    };
    let cache = checked.map_err(|body| Refusal::InvalidParams {
        detail: body.detail,
    })?;
    if let Some(cache) = &cache {
        check_zone(cache, "plan.cache").map_err(|body| Refusal::InvalidParams {
            detail: body.detail,
        })?;
    }
    Ok(cache)
}

/// Allow the new value at admission only after the release that can read it has shipped.
pub(crate) const ACCEPT_TOOL_WAITS: bool = true;

fn admit_cache_mode<T>(
    raw: Option<&Value>,
    prefix: &str,
    checked: Result<T, cortexkit_role_llm_runner::cache::ErrorBody>,
) -> Result<T, cortexkit_role_llm_runner::cache::ErrorBody> {
    if ACCEPT_TOOL_WAITS
        || raw
            .and_then(|cache| cache.get("keep_warm"))
            .and_then(Value::as_str)
            != Some("tool_waits")
    {
        return checked;
    }
    // The old decoder checked the raw key before decoding the mode. Keep that refusal first,
    // and otherwise refuse the new mode as it refused any unknown value.
    if matches!(&checked, Err(body) if body.detail["field"] == format!("{prefix}.key")) {
        return checked;
    }
    Err(cortexkit_role_llm_runner::cache::ErrorBody::invalid_params(
        prefix,
        "expected a cache policy object",
    ))
}

/// Check a creating send's raw cache policy before decoding the rest of the send.
pub fn send_cache(value: &Value) -> Result<(), cortexkit_role_llm_runner::cache::ErrorBody> {
    let checked = cortexkit_role_llm_runner::cache::check_send_value(value);
    let cache = admit_cache_mode(Some(value), "cache", checked)?;
    check_zone(&cache, "cache")
}

/// Refuses a `keep_warm: hours` window whose zone broca doesn't know, naming `<prefix>.hours.tz`.
/// The contract's shape checks leave zones to the runner.
pub fn check_zone(
    cache: &cortexkit_role_llm_runner::cache::Cache,
    prefix: &str,
) -> Result<(), cortexkit_role_llm_runner::cache::ErrorBody> {
    match &cache.hours {
        Some(hours) if !broca_protocol::request::WarmHours::known_zone(&hours.tz) => {
            Err(cortexkit_role_llm_runner::cache::ErrorBody::invalid_params(
                format!("{prefix}.hours.tz"),
                format!("unknown IANA time zone {:?}", hours.tz),
            ))
        }
        _ => Ok(()),
    }
}

#[cfg(test)]
mod cache_tests {
    use super::*;
    use serde_json::json;

    fn cache(value: Value) -> Result<Option<cortexkit_role_llm_runner::cache::Cache>, Refusal> {
        plan_cache(json!({ "cache": value }).as_object().unwrap())
    }

    fn refused_field(value: Value) -> String {
        match cache(value) {
            Err(Refusal::InvalidParams { detail }) => detail["field"].as_str().unwrap().to_owned(),
            other => panic!("expected an invalid_params refusal, got {other:?}"),
        }
    }

    #[test]
    fn a_plan_without_cache_has_no_policy() {
        assert_eq!(plan_cache(json!({}).as_object().unwrap()).unwrap(), None);
    }

    #[test]
    fn a_stored_plan_can_freeze_tool_waits_again() {
        let policy = cache(json!({"ttl": "long", "keep_warm": "tool_waits"}))
            .unwrap()
            .unwrap();
        use broca_protocol::request::KeepWarm;
        assert_eq!(KeepWarm::of(&policy), Some(KeepWarm::ToolWaits));
    }

    #[test]
    fn the_contract_example_is_admitted() {
        let admitted = cache(json!({
            "key": "shared-prefix-v1",
            "ttl": "long",
            "keep_warm": "hours",
            "hours": {"from": "22:00", "to": "06:00", "tz": "Etc/UTC"}
        }))
        .unwrap()
        .unwrap();
        assert_eq!(admitted.key.as_deref(), Some("shared-prefix-v1"));
        assert_eq!(admitted.hours.unwrap().tz, "Etc/UTC");
    }

    #[test]
    fn each_shape_problem_names_its_plan_field() {
        assert_eq!(refused_field(json!({"key": ""})), "plan.cache.key");
        assert_eq!(refused_field(json!({"key": "has space"})), "plan.cache.key");
        assert_eq!(refused_field(json!({"key": 7})), "plan.cache.key");
        assert_eq!(
            refused_field(json!({"ttl": "none", "keep_warm": "auto"})),
            "plan.cache.keep_warm"
        );
        assert_eq!(
            refused_field(json!({"keep_warm": "hours"})),
            "plan.cache.hours"
        );
        assert_eq!(
            refused_field(
                json!({"keep_warm": "hours", "hours": {"from": "24:00", "to": "06:00", "tz": "Etc/UTC"}})
            ),
            "plan.cache.hours.from"
        );
        assert_eq!(
            refused_field(
                json!({"keep_warm": "hours", "hours": {"from": "06:00", "to": "06:00", "tz": "Etc/UTC"}})
            ),
            "plan.cache.hours.to"
        );
        // A lifetime from the removed per-send shape, such as `"1h"`, is refused rather than
        // read as `short` or `long`.
        assert_eq!(refused_field(json!({"ttl": "1h"})), "plan.cache");
    }

    #[test]
    fn an_unknown_zone_is_refused_by_name() {
        assert_eq!(
            refused_field(
                json!({"keep_warm": "hours", "hours": {"from": "22:00", "to": "06:00", "tz": "Mars/Olympus_Mons"}})
            ),
            "plan.cache.hours.tz"
        );
    }
}

#[cfg(test)]
mod sender_tests {
    use super::*;
    use serde_json::json;

    fn senders(value: Value) -> Result<Vec<PlanSender>, Refusal> {
        plan_senders(json!({ "senders": value }).as_object().unwrap())
    }

    #[test]
    fn fork_callers_are_checked_only_on_a_build_serving_forks() {
        for malformed in [
            json!(null),
            json!("not a list"),
            json!({}),
            json!(["caller", 1]),
            json!([""]),
            json!(["duplicate", "duplicate"]),
        ] {
            let plan = json!({ "fork_callers": malformed });
            assert_eq!(
                check_fork_callers(plan.as_object().unwrap(), true),
                Err("plan.fork_callers"),
                "{plan}"
            );
            // Without the group the member is left as it is.
            assert_eq!(check_fork_callers(plan.as_object().unwrap(), false), Ok(()));
        }
        let listed = json!({ "fork_callers": ["a", "b"] });
        assert_eq!(
            check_fork_callers(listed.as_object().unwrap(), true),
            Ok(())
        );
        // Admission checks the member exactly when this build declares the group.
        let refusal = parse_plan(
            &json!({"fork_callers": [""]}),
            CompactionSupport::Unsupported,
        )
        .unwrap_err();
        assert_eq!(
            refusal == Refusal::invalid("plan.fork_callers"),
            FORK_ANSWER_SERVED,
            "{refusal:?}"
        );
    }

    #[test]
    fn succession_is_checked_before_ordinary_plan_fields() {
        for (senders, field) in [
            (
                json!([{"module":"a","succeeds":"a"}]),
                "plan.senders[0].succeeds",
            ),
            (
                json!([{"module":"b","succeeds":""}]),
                "plan.senders[0].succeeds",
            ),
            (
                json!([{"module":"b","succeeds":null}]),
                "plan.senders[0].succeeds",
            ),
            (
                json!([{"module":"b","succeeds":"a"},{"module":"c","succeeds":"a"}]),
                "plan.senders[1].succeeds",
            ),
        ] {
            assert_eq!(
                parse_plan(&json!({"senders":senders}), CompactionSupport::Unsupported)
                    .unwrap_err(),
                Refusal::invalid(field)
            );
        }
    }

    #[test]
    fn notice_yield_admits_owner_and_peer_entries_in_a_scoped_plan() {
        let composition = json!({"providers": [{"provider": "p", "tools": []}],
            "step_transform_items": []});
        let plan = parse_plan(
            &json!({
                "tool_items": [{"provider": "p", "params": {}}],
                "system_text_items": [], "step_transform_items": [],
                "composition_digest":
                    cortexkit_role_tool_provider::catalog::composition_digest(&composition)
                        .unwrap(),
                "composition": composition,
                "senders": [{"module": "gateway", "person": true, "yields": true},
                    {"module": "voice", "yields": true}, {"module": "aft"}],
            }),
            CompactionSupport::Unsupported,
        )
        .unwrap();
        assert!(plan.senders[0].person);
        assert!(!plan.senders[1].person);
        assert!(plan.senders[0].yields);
        assert!(plan.senders[1].yields);
        assert!(!plan.senders[2].yields);
        for (senders, field) in [
            (
                json!([{"module":"gateway","person":"yes"}]),
                "plan.senders[0].person",
            ),
            (
                json!([{"module":"gateway","yields":"yes"}]),
                "plan.senders[0].yields",
            ),
        ] {
            assert_eq!(
                parse_plan(&json!({"senders":senders}), CompactionSupport::Unsupported)
                    .unwrap_err(),
                Refusal::invalid(field)
            );
        }
    }

    #[test]
    fn notice_yield_refuses_any_grant_without_a_scope_owner() {
        for yields in [false, true] {
            let raw = json!({"senders": [{"module":"other"},{"module":"voice","yields":yields}]});
            let plan = raw.as_object().unwrap();
            check_plan_call_yield(plan, Some("owner")).unwrap();
            assert_eq!(
                check_plan_call_yield(plan, None).unwrap_err(),
                Refusal::invalid("plan.senders[1].yields")
            );
        }
    }

    #[test]
    fn senders_are_read_with_their_grants() {
        assert_eq!(plan_senders(&Map::new()).unwrap(), Vec::new());
        assert_eq!(senders(Value::Null).unwrap(), Vec::new());
        let read = senders(json!([
        {"module": "ck-mc", "idle_start": true, "templates": [{"id": "t", "text": "{n} tools {k}", "slots": {"n": {"type": "integer", "min": 0, "max": 100}, "k": {"type": "enum", "values": ["a"]}}}]},
        {"module": "other"}
    ])).unwrap();
        assert_eq!(read[0].module, "ck-mc");
        assert!(read[0].idle_start);
        assert_eq!(read[0].templates[0].id, "t");
        assert_eq!(read[0].templates[0].text, "{n} tools {k}");
        assert_eq!(
            read[0].templates[0].slots,
            BTreeMap::from([
                (
                    "k".into(),
                    SlotType::Enum {
                        values: vec!["a".into()]
                    }
                ),
                ("n".into(), SlotType::Integer { min: 0, max: 100 }),
            ])
        );
        assert!(!read[1].idle_start);
        assert!(read[1].templates.is_empty());
    }

    /// Malformed sender declarations use the published plan.senders refusal field.
    #[test]
    fn malformed_senders_are_refused_by_field() {
        for value in [
            json!({}),
            json!([{"idle_start": true}]),
            json!([{"module": "m", "idle_start": "yes"}]),
            json!([{"module": "m"}, {"module": "m"}]),
            json!([{"module": "m", "templates": [{"id": "t", "text_with_slots": "x", "digest": "a".repeat(64)}]}]),
            json!([{"module": "m", "templates": [{"id": "t", "text": "{s}", "slots": {"s": {"type": "string"}}}]}]),
            json!([{"module": "m", "templates": [{"id": "t", "text": "{n}", "slots": {"n": {"type": "integer", "min": 5, "max": 1}}}]}]),
            json!([{"module": "m", "templates": [{"id": "t", "text": "{n}", "slots": {"n": {"type": "integer", "min": 0}}}]}]),
            json!([{"module": "m", "templates": [{"id": "t", "text": "{e}", "slots": {"e": {"type": "enum", "values": []}}}]}]),
            json!([{"module": "m", "templates": [{"id": "t", "text": "x"}, {"id": "t", "text": "y"}]}]),
            json!([{"module": "m", "templates": [{"id": "t", "text": "{missing}"}]}]),
        ] {
            assert_eq!(
                senders(value.clone()).unwrap_err(),
                Refusal::invalid("plan.senders"),
                "{value}"
            );
        }
    }
}

#[cfg(test)]
mod unsupported_output_refs_tests {
    use super::*;

    #[test]
    fn unsupported_output_refs_is_diagnosed_before_other_plan_fields() {
        for key in [
            "items",
            "tool_items",
            "system_text_items",
            "step_transform_items",
            "compaction_item",
        ] {
            for flag in [Value::Bool(true), Value::Bool(false), Value::Null] {
                let mut plan = serde_json::json!({});
                let item = serde_json::json!({"output_refs":flag});
                plan[key] = if key == "compaction_item" {
                    item
                } else {
                    serde_json::json!([item])
                };
                let refusal = parse_plan(&plan, CompactionSupport::Supported).unwrap_err();
                assert_eq!(refusal.code(), "invalid_params");
                assert_eq!(
                    refusal.detail()["field"],
                    "plan.items[].output_refs",
                    "{plan}"
                );
            }
        }
    }

    #[test]
    fn unsupported_output_refs_precedes_tools_and_system_overrides() {
        for flag in [true, false] {
            let params = serde_json::json!({"tools":[],"system":"override","plan":{"items":[{"output_refs":flag}]}});
            let refusal = check_send_members(params.as_object().unwrap()).unwrap_err();
            assert_eq!(refusal.detail()["field"], "plan.items[].output_refs");
        }
    }

    #[test]
    fn provider_params_are_not_plan_members_and_existing_override_refusals_remain() {
        let params = serde_json::json!({"plan":{"tool_items":[{"params":{"output_refs":true}}]}});
        check_send_members(params.as_object().unwrap()).unwrap();
        let params = serde_json::json!({"tools":[],"plan":{"items":[]}});
        assert_eq!(
            check_send_members(params.as_object().unwrap())
                .unwrap_err()
                .detail()["field"],
            "tools"
        );
    }

    /// A plan with one tool item for `p`, whose item carries `output_refs` when given.
    fn tool_plan(output_refs: Option<Value>) -> Value {
        let composition = serde_json::json!({"providers": [{"provider": "p", "tools": []}], "step_transform_items": []});
        let mut item = serde_json::json!({"provider": "p", "params": {}});
        if let Some(flag) = output_refs {
            item["output_refs"] = flag;
        }
        serde_json::json!({
            "tool_items": [item], "system_text_items": [], "step_transform_items": [],
            "composition_digest":
                cortexkit_role_tool_provider::catalog::composition_digest(&composition).unwrap(),
            "composition": composition,
        })
    }

    #[test]
    fn a_runner_with_the_group_accepts_boolean_members_and_refuses_any_other_value() {
        let supported = OutputRefsSupport::Supported;
        for flag in [None, Some(Value::Bool(true)), Some(Value::Bool(false))] {
            let plan = tool_plan(flag);
            parse_plan_with(&plan, CompactionSupport::Supported, supported)
                .unwrap_or_else(|refusal| panic!("{plan} refused: {refusal:?}"));
            check_send_members_with(
                serde_json::json!({"plan": plan}).as_object().unwrap(),
                supported,
            )
            .unwrap();
        }
        for flag in [Value::Null, serde_json::json!("true"), serde_json::json!(1)] {
            let plan = tool_plan(Some(flag));
            let refusal =
                parse_plan_with(&plan, CompactionSupport::Supported, supported).unwrap_err();
            assert_eq!(
                refusal.detail()["field"],
                "plan.items[].output_refs",
                "{plan}"
            );
            let refusal = check_send_members_with(
                serde_json::json!({"plan": plan}).as_object().unwrap(),
                supported,
            )
            .unwrap_err();
            assert_eq!(refusal.detail()["field"], "plan.items[].output_refs");
        }
    }

    #[test]
    fn the_plain_entry_points_refuse_as_a_runner_without_the_group() {
        for flag in [true, false] {
            let plan = tool_plan(Some(Value::Bool(flag)));
            assert_eq!(
                parse_plan(&plan, CompactionSupport::Supported)
                    .unwrap_err()
                    .detail()["field"],
                "plan.items[].output_refs"
            );
            assert_eq!(
                parse_plan_with(
                    &plan,
                    CompactionSupport::Supported,
                    OutputRefsSupport::Unsupported
                )
                .unwrap_err()
                .detail()["field"],
                "plan.items[].output_refs"
            );
        }
        parse_plan(&tool_plan(None), CompactionSupport::Supported).unwrap();
    }
}

#[cfg(test)]
mod reply_method_tests {
    use super::*;
    use cortexkit_role_llm_runner::capabilities::REPLY_METHOD;
    use serde_json::json;

    #[test]
    fn undeclared_reply_method_refuses_the_member_before_other_plan_checks() {
        let refusal = parse_new_plan(
            &json!({"reply_method":"say"}),
            CompactionSupport::Supported,
            OutputRefsSupport::Supported,
            &[],
        )
        .unwrap_err();
        assert_eq!(refusal.detail()["field"], "plan.reply_method");
    }

    #[test]
    fn declared_reply_method_refuses_every_invalid_value_before_other_plan_checks() {
        for value in [Value::Null, json!(1), json!({"say":null}), json!("future")] {
            let refusal = parse_new_plan(
                &json!({"reply_method":value}),
                CompactionSupport::Supported,
                OutputRefsSupport::Supported,
                &[REPLY_METHOD],
            )
            .unwrap_err();
            assert_eq!(refusal.detail()["field"], "plan.reply_method", "{value}");
        }
    }
}

#[cfg(test)]
mod answer_check_tests {
    use super::*;
    use cortexkit_role_llm_runner::{answer_check, capabilities};
    use serde_json::json;

    #[test]
    fn answer_check_requires_the_group_and_a_valid_reminder() {
        let declared = &[capabilities::ANSWER_CHECK, capabilities::CALL_YIELD];
        let check = |value: Value, groups: &[&str]| {
            parse_new_plan(
                &json!({"answer_check": value}),
                CompactionSupport::Supported,
                OutputRefsSupport::Supported,
                groups,
            )
            .unwrap_err()
            .detail()["field"]
                .clone()
        };
        let valid = json!({"tool": "send_answer", "text": "Please send your answer."});
        assert_eq!(
            check(valid.clone(), &[]),
            answer_check::PLAN_ANSWER_CHECK_FIELD
        );
        for invalid in [
            Value::Null,
            json!({"tool": "send_answer", "text": "  "}),
            json!({"tool": "send_answer", "text": "reply", "extra": true}),
            json!({"tool": "bad name", "text": "reply"}),
            json!({"tool": "send_answer", "text": "é".repeat(1025)}),
        ] {
            assert_eq!(
                check(invalid, declared),
                answer_check::PLAN_ANSWER_CHECK_FIELD
            );
        }
        let composition = json!({"providers": [], "step_transform_items": []});
        let mut plan = json!({
            "tool_items": [], "system_text_items": [], "step_transform_items": [],
            "composition_digest": cortexkit_role_tool_provider::catalog::composition_digest(&composition).unwrap(),
            "composition": composition,
        });
        let parse = |plan: &Value| {
            parse_new_plan(
                plan,
                CompactionSupport::Supported,
                OutputRefsSupport::Supported,
                declared,
            )
            .unwrap()
        };
        let plain = parse(&plan);
        plan["answer_check"] = valid;
        // A missing tool suppresses the reminder at run time, not admission of the plan.
        let marked = parse(&plan);
        assert_ne!(plain.identity, marked.identity);
        assert_eq!(serde_json::from_str::<Value>(&marked.text).unwrap(), plan);
        assert_eq!(
            parse_plan(&plan, CompactionSupport::Supported)
                .unwrap_err()
                .detail()["field"],
            answer_check::PLAN_ANSWER_CHECK_FIELD
        );
    }
}

#[cfg(test)]
mod turn_end_word_tests {
    use super::*;
    use serde_json::json;

    fn worded(word: Value) -> Value {
        let mut plan = json!({
            "tool_items": [], "system_text_items": [], "step_transform_items": [],
            "composition": {"providers": [], "step_transform_items": []},
        });
        plan["composition_digest"] = json!(
            cortexkit_role_tool_provider::catalog::composition_digest(&plan["composition"])
                .unwrap()
        );
        plan["turn_end_word"] = word;
        plan
    }

    fn refused_field(plan: &Value, declared: &[&str]) -> Value {
        parse_new_plan(
            plan,
            CompactionSupport::Supported,
            OutputRefsSupport::Supported,
            declared,
        )
        .unwrap_err()
        .detail()["field"]
            .clone()
    }

    #[test]
    fn a_runner_without_the_group_refuses_any_word_before_reading_the_rest_of_the_plan() {
        for word in [json!("sent"), json!(""), Value::Null] {
            assert_eq!(
                refused_field(&worded(word.clone()), &[]),
                "plan.turn_end_word",
                "{word}"
            );
            // Even a plan that is otherwise malformed names the word first.
            assert_eq!(
                refused_field(&json!({"turn_end_word": word}), &[]),
                "plan.turn_end_word"
            );
        }
        let mut plain = worded(Value::Null);
        plain.as_object_mut().unwrap().remove("turn_end_word");
        parse_new_plan(
            &plain,
            CompactionSupport::Supported,
            OutputRefsSupport::Supported,
            &[],
        )
        .unwrap();
    }

    #[test]
    fn broca_admits_a_well_formed_word_and_refuses_any_other_shape() {
        let mut plain = worded(Value::Null);
        plain.as_object_mut().unwrap().remove("turn_end_word");
        let plain = parse_plan(&plain, CompactionSupport::Supported).unwrap();
        for word in ["sent".to_owned(), "é".repeat(16), "a".repeat(32)] {
            let plan = worded(json!(word));
            let admitted = parse_plan(&plan, CompactionSupport::Supported)
                .unwrap_or_else(|refusal| panic!("{plan} refused: {refusal:?}"));
            // The word is kept in the stored plan text, and like any member it changes the
            // plan's identity.
            let stored: Value = serde_json::from_str(&admitted.text).unwrap();
            assert_eq!(stored["turn_end_word"], json!(word));
            assert_ne!(admitted.identity, plain.identity);
        }
        for word in [
            Value::Null,
            json!(42),
            json!(""),
            json!(" sent"),
            json!("sent "),
            json!("a".repeat(33)),
            json!("se\nnt"),
            json!("se\tnt"),
            json!("se\u{2028}nt"),
        ] {
            assert_eq!(
                refused_field(&worded(word.clone()), TURN_END_WORD_GROUPS),
                "plan.turn_end_word",
                "{word}"
            );
            assert_eq!(
                parse_plan(&worded(word.clone()), CompactionSupport::Supported)
                    .unwrap_err()
                    .detail()["field"],
                "plan.turn_end_word",
                "{word}"
            );
        }
        // A malformed word is named before the rest of an otherwise malformed plan.
        assert_eq!(
            refused_field(&json!({"turn_end_word": ""}), TURN_END_WORD_GROUPS),
            "plan.turn_end_word"
        );
    }
}

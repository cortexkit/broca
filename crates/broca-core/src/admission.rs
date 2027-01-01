//! Compact durable facts needed by admission before replaying a log tail.
//!
//! The checkpoint is a projection of the session's log, never an authority independent of it.
//! Callers accept it only at the store watermark and then fold every durable record through the
//! log head.

use std::sync::Arc;

use broca_protocol::{
    canonical_json_bytes,
    content::Message,
    request::{SubmissionRequest, Tool},
    BindPrincipal, RunId, SessionScope,
};
use broca_records::record::{FrozenPlan, OpaqueJson, PlanManifest};
use serde::{Deserialize, Serialize};

mod selected_turn;

pub use selected_turn::{selected_turn_identity_digest, SelectedTurnIdentityDigest};

fn logical_input(request: &SubmissionRequest) -> std::borrow::Cow<'_, [Message]> {
    if request.content.is_empty() {
        return std::borrow::Cow::Borrowed(&request.input);
    }
    let mut input = request.input.clone();
    for message in &mut input {
        message
            .content
            .retain(|block| !matches!(block, broca_protocol::ContentBlock::Media(_)));
    }
    std::borrow::Cow::Owned(input)
}

/// Return the first caller-payload field that differs between two deterministic sends.
///
/// The exhaustive destructuring is intentional: adding a submission field cannot silently
/// escape send-id identity checks. [`submission_identity_digest`] serializes this same field set.
pub fn submission_difference(
    existing: &SubmissionRequest,
    requested: &SubmissionRequest,
) -> Option<&'static str> {
    let SubmissionRequest {
        urgent_yield: _, // Compared from the stored identity digest, not the queued request.
        message_marks: _,
        // Checked against the session's own policy instead: once frozen it can't change, so a
        // retry carrying another one is refused for that.
        retention_policy: _,
        route_decision_id: existing_route_decision_id,
        account_route: existing_account_route,
        staged_uploads: _,
        content: existing_content,
        directives: existing_directives,
        project_id: _, // Record the bind in the log, but Some/None must not change send-id identity.
        principal: _,  // Same send from two principals is one send; the principal is only recorded.
        scope: _, // The route's scope stamp: checked against the session's owner, never part of send identity.
        first_plan_folder_epoch: _, // Runner evidence, not part of the caller's payload.
        on_restart: existing_on_restart,
        refuse_spend_limit: existing_refuse_spend_limit,
        model: existing_model,
        input: _,
        tools: existing_tools,
        policy_allowed: existing_policy_allowed,
        tool_choice: existing_tool_choice,
        generation: existing_generation,
        cache: existing_cache,
        budget: existing_budget,
        auth: existing_auth,
        context_limit: existing_context_limit,
        work_class: _,
        variant: existing_variant,
        reasoning_mode: existing_reasoning_mode,
        service_tier: existing_service_tier,
        service_tier_level: existing_service_tier_level,
        stop_when: existing_stop_when,
        context_management: existing_context_management,
        inherit_frozen: existing_inherit_frozen,
        structured_output: existing_structured_output,
        // Compared from the stored identity digest instead (`digest_client_message_id`): a
        // request rebuilt from a durable `Queued` record never carries it.
        client_message_id: _,
    } = existing;
    let SubmissionRequest {
        urgent_yield: _,
        message_marks: _,
        retention_policy: _,
        route_decision_id: requested_route_decision_id,
        account_route: requested_account_route,
        staged_uploads: _,
        content: requested_content,
        directives: requested_directives,
        project_id: _, // Record the bind in the log, but Some/None must not change send-id identity.
        principal: _,  // Same send from two principals is one send; the principal is only recorded.
        scope: _, // The route's scope stamp: checked against the session's owner, never part of send identity.
        first_plan_folder_epoch: _,
        on_restart: requested_on_restart,
        refuse_spend_limit: requested_refuse_spend_limit,
        model: requested_model,
        input: _,
        tools: requested_tools,
        policy_allowed: requested_policy_allowed,
        tool_choice: requested_tool_choice,
        generation: requested_generation,
        cache: requested_cache,
        budget: requested_budget,
        auth: requested_auth,
        context_limit: requested_context_limit,
        work_class: _,
        variant: requested_variant,
        reasoning_mode: requested_reasoning_mode,
        service_tier: requested_service_tier,
        service_tier_level: requested_service_tier_level,
        stop_when: requested_stop_when,
        context_management: requested_context_management,
        inherit_frozen: requested_inherit_frozen,
        structured_output: requested_structured_output,
        client_message_id: _,
    } = requested;

    let inherits_limit = |inherited: &std::collections::BTreeSet<_>| {
        inherited.contains(&broca_protocol::request::InheritedParam::ContextLimit)
    };
    [
        (
            existing_route_decision_id != requested_route_decision_id,
            "route_decision_id",
        ),
        (
            existing_account_route != requested_account_route,
            "account_route",
        ),
        (existing_content != requested_content, "content"),
        (existing_directives != requested_directives, "directives"),
        (
            existing_on_restart.unwrap_or_default() != requested_on_restart.unwrap_or_default(),
            "on_restart",
        ),
        (
            existing_refuse_spend_limit != requested_refuse_spend_limit,
            "on_spend_limit",
        ),
        (existing_model != requested_model, "model"),
        (logical_input(existing) != logical_input(requested), "input"),
        (existing_tools != requested_tools, "tools"),
        (
            existing_policy_allowed != requested_policy_allowed,
            "policy_allowed",
        ),
        (existing_tool_choice != requested_tool_choice, "tool_choice"),
        (existing_generation != requested_generation, "generation"),
        (existing_cache != requested_cache, "cache"),
        (existing_budget != requested_budget, "budget"),
        (existing_auth != requested_auth, "auth"),
        (
            // An earlier version put another inherited limit into a queued send than this one
            // puts into its repeat. Neither counts: the run takes it anew when it starts.
            existing_context_limit != requested_context_limit
                && !(inherits_limit(existing_inherit_frozen)
                    && inherits_limit(requested_inherit_frozen)),
            "context_limit",
        ),
        (existing_variant != requested_variant, "variant"),
        (
            existing_reasoning_mode != requested_reasoning_mode,
            "reasoning_mode",
        ),
        (
            existing_service_tier != requested_service_tier,
            "service_tier",
        ),
        (
            existing_service_tier_level != requested_service_tier_level,
            "service_tier_level",
        ),
        (existing_stop_when != requested_stop_when, "stop_when"),
        (
            existing_context_management != requested_context_management,
            "context_management",
        ),
        (
            existing_structured_output != requested_structured_output,
            "structured_output",
        ),
    ]
    .into_iter()
    .find_map(|(differs, field)| differs.then_some(field))
    .or_else(|| inherited_difference(existing_inherit_frozen, requested_inherit_frozen))
}

/// Which `session.send` member two sends differ on in what they leave to the session's frozen
/// config: the first parameter one send omitted (and so inherits) while the other named it. A
/// send that omits `generation` and one that names the same values explicitly are different
/// sends, since only the first follows the session's config.
fn inherited_difference(
    existing: &std::collections::BTreeSet<broca_protocol::request::InheritedParam>,
    requested: &std::collections::BTreeSet<broca_protocol::request::InheritedParam>,
) -> Option<&'static str> {
    broca_protocol::request::InheritedParam::ALL
        .iter()
        .find(|(param, _)| existing.contains(param) != requested.contains(param))
        .map(|(_, member)| *member)
}

#[derive(Serialize, Deserialize)]
struct SubmissionIdentityDigestV1 {
    #[serde(default, rename = "yield", skip_serializing_if = "std::ops::Not::not")]
    urgent_yield: bool,
    /// Normalized display metadata is compared directly, never hashed with message content.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    message_marks: Option<broca_protocol::MessageMarks>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    route_decision_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    account_route: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    directives: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    on_restart: Option<String>,
    #[serde(
        default,
        rename = "on_spend_limit",
        skip_serializing_if = "std::ops::Not::not"
    )]
    refuse_spend_limit: bool,
    version: u8,
    model: String,
    input: String,
    tools: String,
    policy_allowed: String,
    tool_choice: String,
    generation: String,
    cache: String,
    budget: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    auth: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    context_limit: Option<String>,
    /// Omitted when the send carried no variant, so a digest stored before the field existed
    /// still compares equal to the same request today.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    variant: Option<String>,
    /// The send's reasoning mode, as its wire spelling. Omitted when the send named none, for
    /// the same reason as `variant`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    reasoning_mode: Option<String>,
    /// Omitted when the send carried no service tier, for the same reason as `variant`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    service_tier: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    service_tier_level: Option<String>,
    stop_when: String,
    /// Absent when the caller omitted the field, so every digest stored before the field existed
    /// still compares equal to the same request sent today.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    context_management: Option<String>,
    /// The send's delivery mode, as its wire spelling. Absent for `queue`, the default, so
    /// every digest stored before the field existed, and every plain send's digest, is unchanged.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    delivery: Option<String>,
    /// The runner parameters the send leaves to the session's frozen config
    /// (`SubmissionRequest::inherit_frozen`). Absent when empty, so every digest stored before
    /// the field existed, and the digest of every send that inherits nothing, is unchanged.
    #[serde(default, skip_serializing_if = "std::collections::BTreeSet::is_empty")]
    inherit_frozen: std::collections::BTreeSet<broca_protocol::request::InheritedParam>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    conversation_key: Option<String>,
    /// Absent when the send carried no `structured_output`, so every digest stored before the
    /// field existed, and every send without one, is unchanged.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    structured_output: Option<String>,
    /// The send's `client_message_id` (llm-runner 0.5.1 §9.11), the value itself rather than
    /// a digest of it: this is the one durable place broca keeps it. A queued send's retry is
    /// compared against it here, and a display row (once broca serves `history_display`) will
    /// read it back from here. Absent when the send carried
    /// none, so every digest stored before the member existed, and every send without one, is
    /// unchanged. A record holding a digest with it requires the storage feature
    /// `client-message-id/v1`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    client_message_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    content: Option<String>,
}

/// The `client_message_id` a stored identity digest carries, or `None` when it carries none
/// or does not parse. This is how a retry of a queued send is compared, since a request rebuilt
/// from a durable `Queued` record never carries the id itself.
pub fn digest_client_message_id(stored: &str) -> Option<String> {
    serde_json::from_str::<SubmissionIdentityDigestV1>(stored)
        .ok()
        .and_then(|digest| digest.client_message_id)
}

/// Whether the send of a stored identity digest asked for `yield`. A digest without the member, one
/// from before it existed included, is of a send that didn't. For a retry of a queued send, whose
/// request read back from its record doesn't have the flag.
pub fn digest_yields(stored: &str) -> bool {
    serde_json::from_str::<SubmissionIdentityDigestV1>(stored)
        .is_ok_and(|digest| digest.urgent_yield)
}

/// Whether `request` has the messages that a stored identity digest was made from. `None` when the
/// digest doesn't parse. A stored send can hold other words than its sender wrote, because a module
/// may take some of them out; the digest is always that of the request as it came.
pub fn digest_has_input(stored: &str, request: &SubmissionRequest) -> Option<bool> {
    let stored = serde_json::from_str::<SubmissionIdentityDigestV1>(stored).ok()?;
    Some(stored.input == digest_json(serde_json::json!(logical_input(request))))
}

/// A new chat uses defaults for omitted settings. On a retry that could join a run,
/// the `session.send` handler marks those same settings as inherited. Compare the
/// retry with the first send's flags, keeping the distinction between an explicit
/// model and one supplied by the plan. All other fields must still match exactly.
pub fn matches_creating_send(stored: &str, digest: &str) -> bool {
    let Ok(mut first) = serde_json::from_str::<SubmissionIdentityDigestV1>(digest) else {
        return false;
    };
    first
        .inherit_frozen
        .retain(|param| *param == broca_protocol::request::InheritedParam::Model);
    serde_json::to_string(&first).is_ok_and(|candidate| candidate == stored)
}

/// `digest` with the messages of the send whose digest is `stored`. For a repeated send whose text
/// the runner makes itself: it can only be read back from the first send's record, which may hold
/// other words by now.
pub fn digest_with_input_of(digest: &str, stored: &str) -> Option<String> {
    let mut digest = serde_json::from_str::<SubmissionIdentityDigestV1>(digest).ok()?;
    digest.input = serde_json::from_str::<SubmissionIdentityDigestV1>(stored)
        .ok()?
        .input;
    serde_json::to_string(&digest).ok()
}

/// The only member of a stored template's `slots` once their values are gone. No slot can have this
/// name: a slot's name has only lowercase letters, digits and `_`.
const SLOTS_DIGEST: &str = "#sha256";

/// Puts a digest in place of the values that a send gave its template.
///
/// The send's text is made from them, so when a module took a number out of the text, the number
/// must not stay here either. After the text is made, the values only serve to tell whether a
/// repeated send is the same one, and the digest does that as well ([`same_slots_as_stored`]). It
/// stands inside `slots`, so an older build can still read and deliver the send.
pub fn digest_slots(slots: &mut serde_json::Map<String, serde_json::Value>) {
    if !slots.is_empty() {
        let digest = digest_json(std::mem::take(slots).into());
        slots.insert(SLOTS_DIGEST.into(), digest.into());
    }
}

/// Whether a repeated send gives its template the values that the first one gave, of which the
/// first one's record holds `stored`: the values, or their digest.
pub fn same_slots_as_stored(
    repeated: &serde_json::Map<String, serde_json::Value>,
    stored: &serde_json::Map<String, serde_json::Value>,
) -> bool {
    if stored.contains_key(SLOTS_DIGEST) {
        let mut repeated = repeated.clone();
        digest_slots(&mut repeated);
        repeated == *stored
    } else {
        repeated == stored
    }
}

fn digest_json(value: serde_json::Value) -> String {
    crate::request_digest_hex(&canonical_json_bytes(&value))
}

/// Versioned SHA-256 identity for every field used by [`submission_difference`]. Per-field
/// digests retain the existing field-specific reuse error after an actor reopen without storing
/// the request itself. Set-valued policy names are sorted before canonical JSON encoding.
pub fn submission_identity_digest(request: &SubmissionRequest) -> String {
    send_identity_digest(request, broca_protocol::Delivery::Queue)
}

/// [`submission_identity_digest`] for a send with an explicit delivery mode. The mode is part of
/// the send's identity: a retry with the same key and another mode is refused naming
/// `delivery`. `Queue`, the default, digests exactly as a send that never named a mode.
pub fn send_identity_digest(
    request: &SubmissionRequest,
    delivery: broca_protocol::Delivery,
) -> String {
    send_identity_digest_with_conversation_key(request, delivery, None)
}

/// Send identity including the hash of caller routing affinity, without storing the key.
pub fn send_identity_digest_with_conversation_key(
    request: &SubmissionRequest,
    delivery: broca_protocol::Delivery,
    conversation_key: Option<&str>,
) -> String {
    serde_json::to_string(&identity_digest_v1(request, delivery, conversation_key))
        .expect("submission identity digests are JSON-serializable")
}

fn identity_digest_v1(
    request: &SubmissionRequest,
    delivery: broca_protocol::Delivery,
    conversation_key: Option<&str>,
) -> SubmissionIdentityDigestV1 {
    let SubmissionRequest {
        urgent_yield,
        message_marks: _,
        retention_policy: _, // Outside send identity, as `submission_difference` says.
        route_decision_id,
        account_route,
        staged_uploads: _,
        content,
        directives,
        project_id: _, // Record the bind in the log, but Some/None must not change send-id identity.
        principal: _,  // Same send from two principals is one send; the principal is only recorded.
        scope: _, // The route's scope stamp: checked against the session's owner, never part of send identity.
        first_plan_folder_epoch: _,
        on_restart,
        refuse_spend_limit,
        model,
        input: _,
        tools,
        policy_allowed,
        tool_choice,
        generation,
        cache,
        budget,
        auth,
        context_limit,
        work_class: _,
        variant,
        reasoning_mode,
        service_tier,
        service_tier_level,
        stop_when,
        context_management,
        inherit_frozen,
        structured_output,
        client_message_id,
    } = request;
    let mut policy_allowed: Vec<&str> = policy_allowed.iter().map(String::as_str).collect();
    policy_allowed.sort_unstable();
    SubmissionIdentityDigestV1 {
        urgent_yield: *urgent_yield,
        message_marks: normalized_message_marks(request),
        route_decision_id: route_decision_id.clone(),
        account_route: account_route
            .as_ref()
            .map(|route| digest_json(serde_json::json!(route))),
        content: (!content.is_empty()).then(|| digest_json(serde_json::json!(content))),
        directives: directives
            .as_ref()
            .map(|names| digest_json(serde_json::json!(names))),
        version: 1,
        on_restart: (*on_restart == Some(broca_protocol::request::OnRestart::Resume))
            .then(|| digest_json(serde_json::json!("resume"))),
        refuse_spend_limit: *refuse_spend_limit,
        model: digest_json(serde_json::json!(model)),
        input: digest_json(serde_json::json!(logical_input(request))),
        tools: digest_json(serde_json::json!(tools)),
        policy_allowed: digest_json(serde_json::json!(policy_allowed)),
        tool_choice: digest_json(serde_json::json!(tool_choice)),
        generation: digest_json(serde_json::json!(generation)),
        cache: digest_json(serde_json::json!(cache)),
        budget: digest_json(serde_json::json!(budget)),
        auth: auth
            .as_ref()
            .map(|auth| digest_json(serde_json::json!(auth))),
        context_limit: context_limit.map(|limit| digest_json(serde_json::json!(limit))),
        variant: variant
            .as_ref()
            .map(|variant| digest_json(serde_json::json!(variant))),
        reasoning_mode: reasoning_mode.as_ref().map(|mode| mode.as_str().to_owned()),
        service_tier: service_tier.map(|tier| digest_json(serde_json::json!(tier))),
        service_tier_level: service_tier_level.clone(),
        stop_when: digest_json(serde_json::json!(stop_when)),
        context_management: context_management
            .as_ref()
            .map(|value| digest_json(serde_json::json!(value))),
        delivery: (delivery != broca_protocol::Delivery::Queue)
            .then(|| delivery.as_str().to_owned()),
        inherit_frozen: inherit_frozen.clone(),
        conversation_key: conversation_key.map(|key| digest_json(serde_json::json!(key))),
        structured_output: structured_output
            .as_ref()
            .map(|value| digest_json(serde_json::json!(value))),
        client_message_id: client_message_id.clone(),
    }
}

fn normalized_message_marks(request: &SubmissionRequest) -> Option<broca_protocol::MessageMarks> {
    let marks: broca_protocol::MessageMarks =
        serde_json::from_value(serde_json::Value::Object(request.message_marks.clone())).ok()?;
    (marks.speaks_for.is_some() || marks.notice).then_some(marks)
}

/// Identify routing-affinity reuse as well as differences in the submission and delivery.
pub fn send_identity_difference_with_conversation_key(
    stored: &str,
    requested: &SubmissionRequest,
    delivery: broca_protocol::Delivery,
    conversation_key: Option<&str>,
) -> Option<&'static str> {
    let Ok(stored) = serde_json::from_str::<SubmissionIdentityDigestV1>(stored) else {
        return Some("request identity");
    };
    if stored.version != 1 {
        return Some("request identity");
    }
    let requested = identity_digest_v1(requested, delivery, conversation_key);
    [
        (
            stored
                .message_marks
                .as_ref()
                .and_then(|marks| marks.speaks_for.as_ref())
                != requested
                    .message_marks
                    .as_ref()
                    .and_then(|marks| marks.speaks_for.as_ref()),
            "speaks_for",
        ),
        (
            stored
                .message_marks
                .as_ref()
                .is_some_and(|marks| marks.notice)
                != requested
                    .message_marks
                    .as_ref()
                    .is_some_and(|marks| marks.notice),
            "notice",
        ),
        (
            stored
                .message_marks
                .as_ref()
                .is_some_and(|marks| marks.keep)
                != requested
                    .message_marks
                    .as_ref()
                    .is_some_and(|marks| marks.keep),
            "keep",
        ),
        (
            stored.route_decision_id != requested.route_decision_id,
            "route_decision_id",
        ),
        (stored.urgent_yield != requested.urgent_yield, "yield"),
        (
            stored.account_route != requested.account_route,
            "account_route",
        ),
        (
            stored.client_message_id != requested.client_message_id,
            "client_message_id",
        ),
        (stored.content != requested.content, "content"),
        (stored.directives != requested.directives, "directives"),
        (stored.delivery != requested.delivery, "delivery"),
        (
            stored.conversation_key != requested.conversation_key,
            "conversation_key",
        ),
        (stored.on_restart != requested.on_restart, "on_restart"),
        (
            stored.refuse_spend_limit != requested.refuse_spend_limit,
            "on_spend_limit",
        ),
        (stored.model != requested.model, "model"),
        (stored.input != requested.input, "input"),
        (stored.tools != requested.tools, "tools"),
        (
            stored.policy_allowed != requested.policy_allowed,
            "policy_allowed",
        ),
        (stored.tool_choice != requested.tool_choice, "tool_choice"),
        (stored.generation != requested.generation, "generation"),
        (stored.cache != requested.cache, "cache"),
        (stored.budget != requested.budget, "budget"),
        (stored.auth != requested.auth, "auth"),
        (
            stored.context_limit != requested.context_limit,
            "context_limit",
        ),
        (stored.variant != requested.variant, "variant"),
        (
            stored.reasoning_mode != requested.reasoning_mode,
            "reasoning_mode",
        ),
        (
            stored.service_tier != requested.service_tier,
            "service_tier",
        ),
        (
            stored.service_tier_level != requested.service_tier_level,
            "service_tier_level",
        ),
        (stored.stop_when != requested.stop_when, "stop_when"),
        (
            stored.context_management != requested.context_management,
            "context_management",
        ),
        (
            stored.structured_output != requested.structured_output,
            "structured_output",
        ),
    ]
    .into_iter()
    .find_map(|(differs, field)| differs.then_some(field))
    .or_else(|| inherited_difference(&stored.inherit_frozen, &requested.inherit_frozen))
}

pub use crate::budget_kernel::{BudgetReplayStateV1, BUDGET_REPLAY_STATE_VERSION};

/// Who has driven a session, folded from every one of its `RunStarted` records.
///
/// Admission decides from this whether a send may enter the session: a scoped session accepts
/// only its scope's owner, an unscoped one may adopt a scope only when every earlier episode
/// recorded that owner as its principal, and an unscoped one otherwise accepts only the
/// principal of its first send. Those rules read the WHOLE history, and the materialized fast
/// path at admission reads only a log tail, so the history is summarised here rather than
/// re-read on every send.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SessionOwnershipV1 {
    /// How many episodes (`RunStarted` records) have been folded.
    #[serde(default)]
    pub episodes: u64,
    /// The scope the session's latest scoped `RunStarted` froze. Every episode repeats it until
    /// its owner reopens the scope at a later epoch; the episode that reopens it records the new
    /// epoch, and that is the scope later sends are judged against. `None` while the session is
    /// unscoped. Builds that kept the first scope here never admitted a later epoch, so for
    /// the histories they wrote the first and the latest scope are the same.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scope: Option<SessionScope>,
    /// The principal recorded on the session's first episode. `None` when there is no episode
    /// yet, or the first episode recorded none (the bind carried none, or it predates principal
    /// recording); `episodes` tells the two apart.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub first_principal: Option<BindPrincipal>,
    /// Whether any episode recorded no principal. Such a session can never adopt a scope,
    /// because nothing says who drove that episode.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub any_unrecorded_principal: bool,
    /// Every distinct principal an episode recorded, in the order each first appeared.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub recorded_principals: Vec<BindPrincipal>,
    /// The session's first episode, which admitted it: its run id and the names of the tools
    /// it was admitted with. `None` before any episode, and in a summary stored before this
    /// member existed, which a reader then treats as unknown.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub first_episode: Option<FirstEpisodeV1>,
    /// The latest distinct episode manifest. Refreshes do not replace the first episode's
    /// identity; unchanged sessions omit this field and retain their original checkpoint bytes.
    /// Older summaries also omit it because their episodes shared the first manifest.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub latest_manifest: Option<Arc<PlanManifest>>,
    /// Whether the log contains session-change facts. False is omitted so unrefreshed logs
    /// retain their old checkpoint bytes and admission need not probe for change records.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub session_change_recorded: bool,
    /// Versioned sender-policy fold, present only for histories with session-change records.
    /// Missing on an older refreshed checkpoint means the complete log must be folded again.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sender_admission: Option<SenderAdmissionV1>,
    /// Whether this summary was folded by a build that records the first episode's frozen
    /// plan manifest. A summary stored by an older build, or
    /// re-stored by one after a rollback, lacks it and may have dropped a manifest, so it is
    /// treated like a summary that does not exist: admission folds the session's whole log
    /// instead of building on it.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub plan_manifest_folded: bool,
    /// The scope (owner and `ref`) whose `route.bind` first reserved the session's storage
    /// address, read from the session inventory, never from the log. Admission fills it in only
    /// while the session has no episode, and only then does it apply: until a first send is
    /// admitted the history names no owner, so without it any route naming the same harness and
    /// session could become the session's first principal and lock the reserving owner out.
    /// `None` when the address was reserved without a stamp, predates reservations, or the
    /// session already has episodes. Never serialized: a checkpoint summarises history, and this
    /// is not history.
    #[serde(skip)]
    pub reservation: Option<crate::scope_admission::ScopeReservation>,
}

impl Default for SessionOwnershipV1 {
    /// The summary of a session with no episode yet, folded by this build.
    fn default() -> Self {
        Self {
            episodes: 0,
            scope: None,
            first_principal: None,
            any_unrecorded_principal: false,
            recorded_principals: Vec::new(),
            first_episode: None,
            latest_manifest: None,
            session_change_recorded: false,
            sender_admission: None,
            plan_manifest_folded: true,
            reservation: None,
        }
    }
}

/// The episode that admitted a session, as its `RunStarted` froze it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct FirstEpisodeV1 {
    pub run_id: RunId,
    /// The model-facing names of the tools the episode was admitted with, in their order.
    pub tool_names: Vec<String>,
    /// The first episode's plan facts, derived in memory from its stored start.
    #[serde(skip)]
    pub plan: Option<Arc<FrozenPlan>>,
    #[serde(skip)]
    pub mid_run_apply: bool,
}

impl FirstEpisodeV1 {
    /// Capture the first run's baseline without retaining its decoded setup. The planned
    /// baseline names the manifest's tools in manifest order; only a plan-less one uses the
    /// run's own tool list.
    pub fn new(run_id: RunId, tools: &[Tool], manifest: Option<&PlanManifest>) -> Self {
        Self {
            run_id,
            tool_names: manifest
                .map_or(tools, |manifest| manifest.tools.as_slice())
                .iter()
                .map(|tool| tool.name.clone())
                .collect(),
            plan: manifest.map(|manifest| Arc::new(manifest.frozen_plan())),
            mid_run_apply: false,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SenderAdmissionV1 {
    pub version: u32,
    pub accepted_senders: Option<Vec<cortexkit_role_llm_runner::delivery_order::PlanSender>>,
}

/// The senders a session's frozen plan grants, as admission reads them.
pub fn plan_senders(
    plan: &OpaqueJson,
) -> Vec<cortexkit_role_llm_runner::delivery_order::PlanSender> {
    serde_json::from_str::<serde_json::Value>(plan.as_json_text())
        .ok()
        .and_then(|plan| {
            plan.as_object()
                .and_then(|plan| cortexkit_role_llm_runner::delivery_order::plan_senders(plan).ok())
        })
        .unwrap_or_default()
}

impl SessionOwnershipV1 {
    /// Admission policy changes at durable refresh acceptance, independently of when the
    /// execution manifest applies. Already admitted queued submissions keep their admission.
    pub fn effective_senders(&self) -> Vec<cortexkit_role_llm_runner::delivery_order::PlanSender> {
        self.sender_admission
            .as_ref()
            .and_then(|fold| fold.accepted_senders.clone())
            .unwrap_or_else(|| {
                self.latest_manifest
                    .as_ref()
                    .map(|manifest| &manifest.plan)
                    .or_else(|| Some(&self.first_episode.as_ref()?.plan.as_ref()?.plan))
                    .map(plan_senders)
                    .unwrap_or_default()
            })
    }

    /// Identity-only state for cancel/retract checks. The owner cache does not need tool
    /// names or plan facts.
    pub fn for_owner_access(&self) -> Self {
        Self {
            episodes: self.episodes,
            scope: self.scope.clone(),
            first_principal: self.first_principal.clone(),
            any_unrecorded_principal: self.any_unrecorded_principal,
            recorded_principals: self.recorded_principals.clone(),
            first_episode: None,
            latest_manifest: None,
            session_change_recorded: false,
            sender_admission: None,
            plan_manifest_folded: false,
            // Cancel and retract never read the reservation, and this copy can outlive the
            // empty history the reservation applies to.
            reservation: None,
        }
    }
}

#[cfg(test)]
mod tests {
    use broca_protocol::{
        content::{ContentBlock, Message, Role},
        request::{ModelHandle, SubmissionRequest},
        Delivery,
    };

    use super::*;

    fn message(text: &str) -> Message {
        Message {
            turn_system: false,
            tool_addition: None,
            cache_prefix_blocks: None,
            role: Role::User,
            content: vec![ContentBlock::Text { text: text.into() }],
            origin: None,
            ordinal: None,
            tags: Default::default(),
        }
    }

    /// Asking first and ending at once are two different orders at a full spending limit. So a
    /// repeat under the same id may not change one into the other, in memory or from the log.
    #[test]
    fn a_repeat_cant_change_what_happens_at_a_spending_limit() {
        let asks = request("hello");
        let mut ends = asks.clone();
        ends.refuse_spend_limit = true;
        for (first, repeat) in [(&asks, &ends), (&ends, &asks)] {
            assert_eq!(submission_difference(first, repeat), Some("on_spend_limit"));
            assert_eq!(
                send_identity_difference_with_conversation_key(
                    &submission_identity_digest(first),
                    repeat,
                    Delivery::default(),
                    None,
                ),
                Some("on_spend_limit")
            );
        }
        assert_eq!(submission_difference(&ends, &ends.clone()), None);
    }

    /// The send's restart policy no longer changes what a run does at a restart, but it stays
    /// in the send's identity exactly as before, so a retry of a send recorded under either
    /// spelling still matches its run: no policy and `interrupt` digest alike, and `resume`
    /// carries its own member.
    #[test]
    fn on_restart_keeps_its_place_in_send_identity() {
        use broca_protocol::request::OnRestart;
        let digest = |on_restart| {
            let mut request = request("hello");
            request.on_restart = on_restart;
            send_identity_digest(&request, Delivery::Queue)
        };
        let omitted = digest(None);
        assert_eq!(digest(Some(OnRestart::Interrupt)), omitted);
        let resume = digest(Some(OnRestart::Resume));
        assert_ne!(resume, omitted);
        let member = |digest: &str| {
            serde_json::from_str::<serde_json::Value>(digest).unwrap()["on_restart"].clone()
        };
        assert_eq!(member(&omitted), serde_json::Value::Null);
        assert_eq!(
            member(&resume),
            serde_json::to_value(digest_json(serde_json::json!("resume"))).unwrap()
        );
        let mut resumed = request("hello");
        resumed.on_restart = Some(OnRestart::Resume);
        assert_eq!(
            send_identity_difference_with_conversation_key(
                &resume,
                &resumed,
                Delivery::Queue,
                None
            ),
            None
        );
    }

    #[test]
    fn conversation_key_participates_in_send_identity() {
        let request = request("hello");
        let legacy = send_identity_digest(&request, Delivery::Queue);
        assert_eq!(
            send_identity_digest_with_conversation_key(&request, Delivery::Queue, None),
            legacy
        );
        let keyed = send_identity_digest_with_conversation_key(
            &request,
            Delivery::Queue,
            Some("consult:a"),
        );
        assert_ne!(keyed, legacy);
        assert!(
            !keyed.contains("consult:a"),
            "only a hash belongs in run data"
        );
        assert_eq!(
            send_identity_difference_with_conversation_key(
                &keyed,
                &request,
                Delivery::Queue,
                Some("consult:a")
            ),
            None
        );
        for key in [None, Some("consult:b")] {
            assert_eq!(
                send_identity_difference_with_conversation_key(
                    &keyed,
                    &request,
                    Delivery::Queue,
                    key
                ),
                Some("conversation_key")
            );
        }
        assert_eq!(
            send_identity_difference_with_conversation_key(
                &legacy,
                &request,
                Delivery::Queue,
                Some("consult:a")
            ),
            Some("conversation_key")
        );
    }

    #[test]
    fn legacy_send_identity_bytes_are_pinned() {
        assert_eq!(
            submission_identity_digest(&request("hello")),
            r#"{"version":1,"model":"c5dbb399b46de938a059bde30f33175be1e2d7fb823a01e60decafb956c62fd5","input":"88d732a13b910aeb6b247d174228f3ad9225fdc6ee34b2c83da34123b89f89e8","tools":"4f53cda18c2baa0c0354bb5f9a3ecbe5ed12ab4d8e11ba873c2f11161202b945","policy_allowed":"4f53cda18c2baa0c0354bb5f9a3ecbe5ed12ab4d8e11ba873c2f11161202b945","tool_choice":"d7522ccd58caaccd080ff42fc701046086ea73d690df7b1b597b620e0aa33284","generation":"44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a","cache":"74234e98afe7498fb5daf1f36ac2d78acc339464f950703b8c019892f982b90b","budget":"74234e98afe7498fb5daf1f36ac2d78acc339464f950703b8c019892f982b90b","stop_when":"4f53cda18c2baa0c0354bb5f9a3ecbe5ed12ab4d8e11ba873c2f11161202b945"}"#
        );
    }

    fn request(text: &str) -> SubmissionRequest {
        SubmissionRequest {
            urgent_yield: false,
            message_marks: Default::default(),
            retention_policy: None,
            account_route: None,
            route_decision_id: None,
            service_tier_level: None,
            staged_uploads: None,
            content: Vec::new(),
            directives: None,
            on_restart: None,
            refuse_spend_limit: false,
            scope: Default::default(),
            first_plan_folder_epoch: None,
            project_id: None,
            principal: None,
            model: ModelHandle::new("stub", "queued"),
            input: vec![message(text)],
            tools: Some(Vec::new()),
            policy_allowed: Default::default(),
            tool_choice: Default::default(),
            generation: Default::default(),
            cache: None,
            budget: None,
            auth: None,
            context_limit: None,
            work_class: None,
            variant: None,
            reasoning_mode: None,
            service_tier: None,
            stop_when: Vec::new(),
            context_management: None,
            inherit_frozen: Default::default(),
            structured_output: None,
            client_message_id: None,
        }
    }

    #[test]
    fn creating_retry_preserves_model_omission_and_explicit_parameters() {
        use broca_protocol::request::InheritedParam::{Generation, Model, ToolChoice};
        let mut original = request("first");
        original.inherit_frozen = [Model].into();
        let saved = submission_identity_digest(&original);
        let matches = |repeat: &SubmissionRequest| {
            matches_creating_send(&saved, &submission_identity_digest(repeat))
        };
        let mut repeated = original.clone();
        repeated.inherit_frozen.extend([Generation, ToolChoice]);
        assert!(matches(&repeated));
        let mut named = repeated.clone();
        named.inherit_frozen.remove(&Model);
        assert!(!matches(&named));
        repeated.context_limit = Some(42_000);
        assert!(!matches(&repeated));
    }

    #[test]
    fn account_route_identity_distinguishes_provider_model_and_absence() {
        let base = request("hello");
        let mut routed = base.clone();
        routed.account_route = Some(broca_protocol::request::AccountRoute::new("pool", "model"));
        assert_eq!(submission_difference(&routed, &routed.clone()), None);
        assert_eq!(
            submission_identity_digest(&routed),
            submission_identity_digest(&routed.clone())
        );
        for route in [
            None,
            Some(broca_protocol::request::AccountRoute::new(
                "other-pool",
                "model",
            )),
            Some(broca_protocol::request::AccountRoute::new(
                "pool",
                "other-model",
            )),
        ] {
            let mut different = base.clone();
            different.account_route = route;
            assert_eq!(
                submission_difference(&routed, &different),
                Some("account_route")
            );
            assert_ne!(
                submission_identity_digest(&routed),
                submission_identity_digest(&different)
            );
        }
    }

    /// A queued send of an earlier version holds the window of the run before it as the limit it
    /// inherited, and its repeat holds what that run's caller asked for.
    #[test]
    fn an_inherited_context_limit_is_no_part_of_a_queued_sends_identity() {
        let mut queued = request("same");
        queued.context_limit = Some(180_000);
        let mut repeat = request("same");
        assert_eq!(
            submission_difference(&queued, &repeat),
            Some("context_limit")
        );
        let inherited = broca_protocol::request::InheritedParam::ContextLimit;
        queued.inherit_frozen = [inherited].into();
        assert_eq!(
            submission_difference(&queued, &repeat),
            Some("context_limit")
        );
        repeat.inherit_frozen = [inherited].into();
        assert_eq!(submission_difference(&queued, &repeat), None);
    }

    #[test]
    fn work_class_is_excluded_from_submission_identity() {
        let unclassified = request("same");
        let mut classified = unclassified.clone();
        classified.work_class = Some("mason".into());

        assert_eq!(submission_difference(&unclassified, &classified), None);
        assert_eq!(
            submission_identity_digest(&unclassified),
            submission_identity_digest(&classified)
        );
    }

    /// The reasoning mode is part of a send's identity, so a retry naming another mode is
    /// refused naming it; a send without one keeps the digest it had before the member existed
    /// (pinned by `legacy_send_identity_bytes_are_pinned`).
    #[test]
    fn a_reasoning_mode_is_part_of_send_identity() {
        let plain = request("same");
        let mut persistent = plain.clone();
        persistent.reasoning_mode = Some(broca_protocol::reasoning_mode::ReasoningMode::Persistent);
        assert_eq!(
            submission_difference(&plain, &persistent),
            Some("reasoning_mode")
        );
        let stored = submission_identity_digest(&persistent);
        assert!(
            stored.contains(r#""reasoning_mode":"persistent""#),
            "{stored}"
        );
        assert_eq!(
            send_identity_difference_with_conversation_key(&stored, &plain, Delivery::Queue, None),
            Some("reasoning_mode")
        );
        assert_eq!(
            send_identity_difference_with_conversation_key(
                &stored,
                &persistent,
                Delivery::Queue,
                None
            ),
            None
        );
        assert!(!submission_identity_digest(&plain).contains("reasoning_mode"));
    }
}

#[cfg(test)]
mod message_mark_identity_tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn marks_are_raw_retry_metadata_and_leave_every_existing_hash_unchanged() {
        let plain: SubmissionRequest = serde_json::from_value(json!({
            "model":broca_protocol::ModelHandle::new("fake", "fake"),"input":[]
        }))
        .unwrap();
        let old_bytes = submission_identity_digest(&plain);
        let mut marked = plain.clone();
        marked.message_marks = json!({"speaks_for":{"agent_id":"Ada"}})
            .as_object()
            .unwrap()
            .clone();
        let mut identity: serde_json::Value =
            serde_json::from_str(&submission_identity_digest(&marked)).unwrap();
        assert_eq!(
            identity.as_object_mut().unwrap().remove("message_marks"),
            Some(json!({"speaks_for":{"agent_id":"Ada"}}))
        );
        assert_eq!(
            identity,
            serde_json::from_str::<serde_json::Value>(&old_bytes).unwrap()
        );
        let mut explicit_false = plain;
        explicit_false
            .message_marks
            .insert("notice".into(), json!(false));
        assert_eq!(submission_identity_digest(&explicit_false), old_bytes);
    }
}

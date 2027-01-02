//! The `llm-runner/v1` role's ops as broca serves them: `role.describe`, `session.head`,
//! `run.result`, `run.tool_calls` and `session.baseline`, the per-call dispatch facts on a `session.read` page,
//! and the refusal codes and detail those ops answer with.
//!
//! The role defines these shapes (commons `cortexkit-role-llm-runner`). Most are written here as
//! broca's own types so every byte broca answers is pinned in this crate. The `role.describe`
//! answer and the steer delivery receipt are the role's own types instead, because what they
//! say is defined by the role rather than by broca; golden files pin their bytes all the same. A
//! consumer decodes all of them leniently, so every member that may be absent is skipped when
//! it is.

use broca_protocol::caller::SharedProviderError;
use serde::{Deserialize, Serialize};

use crate::CursorWire;

/// The role this module serves, as its manifest and `role.describe` spell it.
pub const LLM_RUNNER_V1: &str = "llm-runner/v1";

pub use cortexkit_role_llm_runner::ops::SEND_STATUS as OP_SEND_STATUS;
pub use cortexkit_role_llm_runner::send_status::SendStatusRequest;

/// Alias for `send.status`, allowing llm-runner 0.8 callers to use its renamed operation
/// while broca retains the pinned request and reply contract.
pub const OP_SESSION_SEND_STATUS: &str = "session.send_status";

pub const OP_ROLE_DESCRIBE: &str = "role.describe";
pub const OP_SESSION_HEAD: &str = "session.head";
pub const OP_RUN_RESULT: &str = "run.result";
pub const OP_RUN_TOOL_CALLS: &str = "run.tool_calls";
pub const OP_SESSION_BASELINE: &str = "session.baseline";

/// The `role.describe` capability (a broca extension; the llm-runner role has no group for it)
/// saying a tool declared directly on `session.send` may carry `reply: {max_ms}`, and that broca
/// then waits for each of its calls that long or its default wait, whichever is longer, with the
/// value frozen with the run. A caller whose tool holds a call for minutes refuses to start on a runner that does
/// not list it, since such a runner would cut those calls and end the run interrupted.
pub const SEND_TOOL_REPLY_BOUND_CAPABILITY: &str = "send_tool_reply_bound";
pub const SUBSCRIBE_LANES_GROUP: &str = "subscribe_lanes";

pub use broca_protocol::READ_REPLY_MAX_BYTES;
/// The `session.read` byte cap a page stops at when the request names none.
pub const READ_DEFAULT_MAX_BYTES: u64 = READ_REPLY_MAX_BYTES;
/// The largest `session.read` byte cap broca honours; a larger request is capped to it.
pub const READ_MAXIMUM_MAX_BYTES: u64 = READ_REPLY_MAX_BYTES;

/// A send whose delivery mode, or every mode in its ordered list, is undeclared.
/// `detail.delivery` preserves the delivery value the caller sent.
pub use cortexkit_role_llm_runner::errors::DELIVERY_UNSUPPORTED;
/// A paging version no longer names the session's active history.
pub use cortexkit_role_llm_runner::errors::HISTORY_CHANGED;
/// A request member is malformed, unknown, or combined with one it excludes. `detail.field`
/// names it.
pub use cortexkit_role_llm_runner::errors::INVALID_PARAMS;
/// A terminal refusal when an indivisible `session.read` reply exceeds the transport frame
/// limit. The detail is `cortexkit_role_llm_runner::errors::ReplyTooLargeDetail`.
pub use cortexkit_role_llm_runner::errors::REPLY_TOO_LARGE;
/// `after_mid` names no message of the lineage.
pub use cortexkit_role_llm_runner::errors::UNKNOWN_MID;
/// `run.result` names no run of the session.
pub use cortexkit_role_llm_runner::errors::UNKNOWN_RUN;

/// The `detail` of an `invalid_params` or `send_id_reuse` refusal: the request member at fault.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FieldDetail {
    pub field: String,
}

/// Which request member a decode of `params` as `T` failed on, when that can be told: the one
/// member whose removal lets the rest decode (an unknown member of a strict request, or a
/// malformed value), else the member serde names as missing or unknown.
pub fn failing_field<T: serde::de::DeserializeOwned>(
    params: &serde_json::Value,
    error: &serde_json::Error,
) -> Option<String> {
    if let Some(object) = params.as_object() {
        for key in object.keys() {
            let mut rest = object.clone();
            rest.remove(key);
            if serde_json::from_value::<T>(serde_json::Value::Object(rest)).is_ok() {
                return Some(key.clone());
            }
        }
    }
    let message = error.to_string();
    ["missing field `", "unknown field `"]
        .iter()
        .find_map(|prefix| {
            let start = message.find(prefix)? + prefix.len();
            let end = message[start..].find('`')?;
            Some(message[start..start + end].to_owned())
        })
}

/// One tool call of a `session.read` message: what broca recorded about its dispatch.
///
/// `tool_call_id` is the model's id, for display only: a model may use one id in several steps.
/// `call_key` is the call's own key, absent until the call has a durable dispatch intent;
/// `dispatched_to` is the module the call was sent to, absent for a call never sent and for a
/// call whose intent was written before broca recorded its module. `indeterminate` is true while
/// the call has a durable dispatch intent and no result: it may or may not have run.
pub type SessionReadToolCall = cortexkit_role_llm_runner::read::ToolCallAttribution;

/// `session.head` params: none. Strict, so a caller expecting a member that does not exist
/// learns so.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HeadParams {}

/// The most recent run of a session, as `session.head` reports it. It describes that run,
/// never the transcript.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LastRunState {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub awaits: Option<cortexkit_role_llm_runner::awaits::RunAwaits>,
    pub run_id: String,
    pub state: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    /// While the run is paused for an account limit, the earliest time it resumes itself, in
    /// Unix-epoch milliseconds, as its pause recorded it. Absent in every other state.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resume_not_before_ms: Option<u64>,
}

/// `session.head`: snapshot identity is always present, even before the first log exists.
/// Other metadata describes the session's newest durable write.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HeadResponse {
    #[serde(skip)]
    pub mode3: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_run_rich_ui: Option<cortexkit_role_llm_runner::rich_ui::RichUiStamp>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "broca_protocol::reply_method::deserialize_optional"
    )]
    pub last_run_reply_method: Option<broca_protocol::reply_method::ReplyMethod>,
    /// What the plan in force says about replies, absent without a plan. It says nothing about a
    /// stored reply, which has its own stamps.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub plan_reply: Option<broca_protocol::turn_end_stamp::PlanReply>,
    #[serde(skip)]
    pub lineage_id: Option<String>,
    /// The ordinal of the newest message; absent on an empty transcript.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_ordinal: Option<u64>,
    /// First ordinal retained for the model. Public reads still start at 1.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub first_ordinal: Option<u64>,
    /// The last stored entry hidden by the model's compaction marker.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cut: Option<cortexkit_role_llm_runner::read::HeadCut>,
    /// A high-water version of the active history; appends never change it.
    pub history_version: u64,
    /// The last durable control unit, the same cursor a `session.read` page carries.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub head: Option<CursorWire>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_run_state: Option<LastRunState>,
    /// The first queued send visibly waiting for an account to take it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub waiting_send: Option<Box<cortexkit_role_llm_runner::wait_for_account::WaitingSend>>,
    /// The budget evidence of the latest run while its state is paused for `spend_limit`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_run_spend_limit: Option<broca_protocol::SpendLimitReached>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub updated_at: Option<u64>,
    /// The session's prompt-cache clock, present once this broca process has sent a request of
    /// the session since the process started. Absent otherwise.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cache: Option<crate::HeadCacheWire>,
    /// The newest title any send to the session recorded (on a run start, a queued send or a
    /// steer, whichever the log holds last). Absent, never empty, when no send carried one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    /// What a send that names no model can carry (llm-runner 0.5.1 §4.3). With media disabled,
    /// broca states `attachments: "no"`; enabled sessions use their frozen media profile. A
    /// never-written session's answer leaves it out with every other member, as the
    /// conformance kit requires.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input: Option<cortexkit_role_llm_runner::read::HeadInput>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<cortexkit_role_llm_runner::read::HeadModel>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model_change: Option<crate::WaitingModelChange>,
    /// The refusal round routing the next reply, if it is still in force when read.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fallback: Option<cortexkit_role_llm_runner::read::HeadFallback>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub service_tier: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub usage: Option<cortexkit_role_llm_runner::usage::SessionUsage>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sender: Option<cortexkit_role_llm_runner::read::HeadSender>,
    pub incarnation: String,
    /// Content-free retry metadata from the terminal error of `last_run_state`.
    /// Paused, interrupted and successful runs never carry an error summary.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_run_error: Option<cortexkit_role_llm_runner::read::LastRunError>,
    /// The session's storage policy (llm-runner `session_retention`), exactly as its starter's
    /// send carried it or as broca assigned it, and who set it. Absent on a session never
    /// written.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retention_policy: Option<cortexkit_role_llm_runner::session_retention::RetentionPolicy>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retention_state: Option<cortexkit_role_llm_runner::session_retention::RetentionState>,
    /// From the moment its owner released the session until it is deleted: when, and the
    /// earliest time it may be deleted.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub released: Option<cortexkit_role_llm_runner::session_retention::Released>,
    /// The names of the storage formats that a runner has to know to go on with the chat, for each
    /// store that holds a part of it. Only while broca offers to move chats, and absent while
    /// they can't be told.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sealed_formats: Option<cortexkit_role_llm_runner::sealed::Formats>,
}

impl Default for HeadResponse {
    fn default() -> Self {
        Self {
            mode3: false,
            last_run_rich_ui: None,
            last_run_reply_method: None,
            plan_reply: None,
            lineage_id: None,
            last_ordinal: None,
            first_ordinal: None,
            cut: None,
            history_version: 0,
            head: None,
            last_run_state: None,
            waiting_send: None,
            last_run_spend_limit: None,
            updated_at: None,
            cache: None,
            title: None,
            input: None,
            model: None,
            model_change: None,
            fallback: None,
            service_tier: None,
            usage: None,
            sender: None,
            incarnation: "unwritten".into(),
            last_run_error: None,
            retention_policy: None,
            retention_state: None,
            released: None,
            sealed_formats: None,
        }
    }
}

/// Default-off `session.head.input`. Modalities and MIME types are omitted because
/// they add no information when attachment admission is disabled.
pub fn head_input() -> cortexkit_role_llm_runner::read::HeadInput {
    cortexkit_role_llm_runner::read::HeadInput::new(
        cortexkit_role_llm_runner::read::attachments::NO,
    )
}

/// `run.result` params. Strict: the run is the question.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RunResultParams {
    pub run_id: String,
}

/// The final assistant message of a completed run: its text parts joined in order with nothing
/// inserted, reasoning excluded. A final message with no text part answers `text: ""`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FinalMessage {
    pub ordinal: u64,
    pub mid: String,
    pub text: String,
}

/// Accept older status fixtures that predate the usage counters. The shared role totals
/// retain their representation, with broca's optional generation measurements alongside them.
pub(crate) fn deserialize_optional_run_usage<'de, D>(
    deserializer: D,
) -> Result<Option<broca_protocol::usage::RunUsage>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let value = Option::<serde_json::Value>::deserialize(deserializer)?;
    value
        .map(deserialize_run_usage_value)
        .transpose()
        .map_err(serde::de::Error::custom)
}

fn deserialize_run_usage_value(
    mut value: serde_json::Value,
) -> Result<broca_protocol::usage::RunUsage, serde_json::Error> {
    if let Some(object) = value.as_object_mut() {
        object.entry("steps").or_insert(serde_json::json!(0));
        object
            .entry("unreported_steps")
            .or_insert(serde_json::json!(0));
        object
            .entry("by_model")
            .or_insert_with(|| serde_json::Value::Array(Vec::new()));
    }
    serde_json::from_value(value)
}

/// `run.result`: a run's state and, once it completed, its final message. `state` is one of the
/// role's states (`active`, `paused`, `completed`, `max_steps`, `cancelled`, `error`,
/// `interrupted`) or a state of broca's own (`transform_unavailable`), which a consumer decodes
/// as an open string. A run that has not ended carries no `final_message`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RunResultResponse {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub awaits: Option<cortexkit_role_llm_runner::awaits::RunAwaits>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub finish: Option<cortexkit_role_llm_runner::finish::Finish>,
    /// The credential id frozen at admission, as in `run.status`; never an empty string.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub auth_selection: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub directives: Option<Vec<cortexkit_role_llm_runner::directives::Directive>>,
    #[serde(
        default,
        deserialize_with = "deserialize_optional_run_usage",
        skip_serializing_if = "Option::is_none"
    )]
    pub usage: Option<broca_protocol::usage::RunUsage>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detail: Option<broca_protocol::BudgetExhaustedDetail>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub context_ceiling: Option<broca_protocol::ContextCeilingDetail>,
    pub run_id: String,
    pub state: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub spend_limit: Option<Box<broca_protocol::SpendLimitReached>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<SharedProviderError>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub final_message: Option<FinalMessage>,
    /// On an ended run admitted with structured output: its mode, enforcement, what it
    /// produced and whether that validated against the run's frozen schema (the shared role
    /// crate's `StructuredOutputResult`). Absent on a run admitted without it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub structured_output: Option<broca_protocol::structured_output::StructuredOutputResult>,
}

/// `role.describe`: what this build serves of the `llm-runner/v1` role. It describes the build,
/// never a session, so it is the same on every route. The answer is the role's own type, so
/// a member the role adds reaches broca's answer as the role defines it; its bytes are pinned in
/// `tests/golden/role_describe.json`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RoleDescribeResponse {
    #[serde(flatten)]
    pub role: cortexkit_role_llm_runner::describe::RoleDescribe,
    pub session_class: SessionClassCapability,
}

impl RoleDescribeResponse {
    /// Add exact account routes when the writer is enabled. Keep the legacy speed-only
    /// declaration for consumers that do not yet read account-provider support.
    pub fn with_account_service_tiers(
        mut self,
        tiers: std::collections::BTreeMap<
            String,
            cortexkit_role_llm_runner::service_tier::ServiceTiers,
        >,
    ) -> Self {
        self.role.service_tiers_by_provider = Some(tiers);
        self
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SessionClassCapability {
    pub backup_classes: Vec<String>,
}
impl std::ops::Deref for RoleDescribeResponse {
    type Target = cortexkit_role_llm_runner::describe::RoleDescribe;
    fn deref(&self) -> &Self::Target {
        &self.role
    }
}

/// Discovery for a build that can read compaction log records but cannot yet write them.
/// The serving adapter must opt in after installing the provider adapter and ready/model ops.
pub fn broca_role_describe(implementation_version: &str) -> RoleDescribeResponse {
    broca_role_describe_with_writers(implementation_version, false, false, false)
}

/// The `role.describe` capability naming the `delivery_order` group of `session.send`.
pub use cortexkit_role_llm_runner::capabilities::DELIVERY_ORDER as DELIVERY_ORDER_GROUP;
/// The capability group that exposes a run's tool-call ledger.
pub use cortexkit_role_llm_runner::capabilities::RUN_TOOL_CALLS as RUN_TOOL_CALLS_GROUP;

/// Discovery and caller grants use the same supported delivery modes.
pub const DELIVERY_MODES: &[cortexkit_role_llm_runner::delivery_order::Mode] = &[
    cortexkit_role_llm_runner::delivery_order::Mode::ToolResult,
    cortexkit_role_llm_runner::delivery_order::Mode::TurnSystem,
    cortexkit_role_llm_runner::delivery_order::Mode::Steer,
    cortexkit_role_llm_runner::delivery_order::Mode::IdleStart,
];

/// The longest `keep: {days}` broca accepts (llm-runner `session_retention`), which
/// `role.describe` declares as `max_days`.
pub const RETENTION_MAX_DAYS: u32 = 3650;

/// How long a `keep: "none"` session nobody released is kept after its last run, which
/// `role.describe` declares as `max_unreleased_hold_ms`. A starter that crashed before releasing
/// would otherwise leave its session forever.
pub const MAX_UNRELEASED_HOLD_MS: u64 = 86_400_000;

/// Discovery follows all installed writers through one capability calculation. Decoding
/// compaction, retention or hook records alone does not promise to execute those writers.
pub fn broca_role_describe_with_writers(
    implementation_version: &str,
    _compaction_writer: bool,
    retention_writer: bool,
    hook_writer: bool,
) -> RoleDescribeResponse {
    use cortexkit_role_llm_runner::describe::{steer_receipt, Major};
    let mut ops = [
        OP_ROLE_DESCRIBE,
        OP_SESSION_BASELINE,
        "session.read",
        cortexkit_role_llm_runner::ops::SESSION_HISTORY,
        cortexkit_role_llm_runner::ops::SESSION_OUTPUT_REFS,
        cortexkit_role_llm_runner::ops::SESSION_OUTPUT_REF_READ,
        OP_SESSION_HEAD,
        cortexkit_role_llm_runner::ops::SESSION_PLAN_VIEW,
        OP_RUN_RESULT,
        OP_RUN_TOOL_CALLS,
        "run.status",
        "run.admission",
        "run.cancel",
        "session.retract",
        "session.subscribe",
        "session.send",
        cortexkit_role_llm_runner::ops::SESSION_REFRESH,
        cortexkit_role_llm_runner::ops::SESSION_REFRESH_POLICY,
        cortexkit_role_llm_runner::ops::SESSION_FLUSH_PREFIX,
        cortexkit_role_llm_runner::ops::SESSION_SEND_STATUS,
        OP_SEND_STATUS,
        OP_SESSION_SEND_STATUS,
        cortexkit_role_llm_runner::ops::SESSION_PROMOTE,
        cortexkit_role_llm_runner::ops::SESSION_STOP_ALL,
    ]
    .map(String::from)
    .to_vec();
    let mut capabilities = [
        "transcript_reads",
        cortexkit_role_llm_runner::capabilities::SERVES,
        cortexkit_role_llm_runner::capabilities::HOST_HISTORY,
        cortexkit_role_llm_runner::capabilities::HISTORY_DISPLAY,
        cortexkit_role_llm_runner::capabilities::RICH_UI_STAMP,
        cortexkit_role_llm_runner::capabilities::READ_DISPLAY_FACTS,
        cortexkit_role_llm_runner::capabilities::MESSAGE_MARKS,
        cortexkit_role_llm_runner::capabilities::CALL_IDENTITY,
        cortexkit_role_llm_runner::capabilities::OUTPUT_REFS,
        // The whole text of a cut result goes into a file, when a tool of the plan can open it.
        cortexkit_role_llm_runner::capabilities::SAVED_OUTPUT,
        "run_ops",
        cortexkit_role_llm_runner::capabilities::RUN_STATUS,
        cortexkit_role_llm_runner::capabilities::STEP_LIVENESS,
        cortexkit_role_llm_runner::capabilities::FINISH_REASON,
        cortexkit_role_llm_runner::capabilities::HELD_CALLS,
        cortexkit_role_llm_runner::capabilities::RUN_USAGE,
        cortexkit_role_llm_runner::capabilities::SESSION_USAGE,
        cortexkit_role_llm_runner::capabilities::HEAD_SENDER,
        cortexkit_role_llm_runner::capabilities::HEAD_SELECTION,
        cortexkit_role_llm_runner::capabilities::HEAD_FALLBACK,
        cortexkit_role_llm_runner::capabilities::ROUTED_ACCOUNTS,
        cortexkit_role_llm_runner::capabilities::ACCOUNT_ROUTE,
        cortexkit_role_llm_runner::capabilities::ADMISSION_REPORTS,
        cortexkit_role_llm_runner::capabilities::RUN_CANCEL,
        cortexkit_role_llm_runner::capabilities::RUN_CANCEL_BY_INTERRUPT,
        // A run stopped while the model is still answering drops that unfinished reply and
        // tells the model nothing of the stop, so a reader may show words it saw live and
        // say the model doesn't have them (llm-runner §6.2, `stopped_reply`).
        cortexkit_role_llm_runner::capabilities::STOPPED_REPLY,
        cortexkit_role_llm_runner::capabilities::RETRACT,
        cortexkit_role_llm_runner::capabilities::RETRACT_OWN_SEND,
        "dispatch_attribution",
        "streaming",
        cortexkit_role_llm_runner::capabilities::LIVE_EVENTS,
        SUBSCRIBE_LANES_GROUP,
        cortexkit_role_llm_runner::capabilities::BLOCK_ORDER,
        cortexkit_role_llm_runner::capabilities::CALL_OUTCOMES,
        "steer",
        cortexkit_role_llm_runner::capabilities::SEND_PROMOTE,
        cortexkit_role_llm_runner::capabilities::STOP_ALL,
        "queue",
        "interrupt",
        cortexkit_role_llm_runner::capabilities::INTERRUPT_REASON,
        cortexkit_role_llm_runner::capabilities::TURN_DIRECTIVES,
        "plans",
        cortexkit_role_llm_runner::capabilities::SYSTEM_TEXT_DEFAULT,
        // A system-text item's facts are checked at admission and sent unchanged to a
        // provider that declares it reads them.
        cortexkit_role_llm_runner::capabilities::PLAN_FACTS,
        "fetch-plan-optional-tools/v1",
        SEND_TOOL_REPLY_BOUND_CAPABILITY,
        "session_class",
        // Served in the session store, where every head lives.
        cortexkit_role_llm_runner::capabilities::PLAN_VIEW,
        // A plan may carry the word that only ends a turn. Admission checks its shape, it never
        // reaches the model, and `session.plan_view` serves the word of the plan in force.
        cortexkit_role_llm_runner::capabilities::TURN_END_WORD,
        // Reader policies are served in the session store.
        cortexkit_role_llm_runner::capabilities::APP_READERS,
        cortexkit_role_llm_runner::capabilities::STRUCTURED_OUTPUT,
        cortexkit_role_llm_runner::capabilities::SEND_STATUS,
        cortexkit_role_llm_runner::capabilities::MAX_STEPS,
        // All routes honor the cap. ChatGPT counts reasoning toward it, as measured on
        // 26 Nov and 3 Dec 2026. OpenAI routes refuse caps below 16 rather than raising them.
        cortexkit_role_llm_runner::capabilities::MAX_OUTPUT_TOKENS,
        cortexkit_role_llm_runner::capabilities::TEMPERATURE,
        cortexkit_role_llm_runner::capabilities::NO_TOOLS,
        RUN_TOOL_CALLS_GROUP,
        // A mid-session plan change: refresh, its policy and a prefix flush. All three
        // ops are served together, owner-only; the group is declared only then.
        cortexkit_role_llm_runner::capabilities::SESSION_CHANGE,
        // An optional item whose provider gives no answer to a refresh keeps its last one.
        cortexkit_role_llm_runner::capabilities::KEPT_ITEMS,
        // A refresh can wait under `notes_until_rebuild`: until a run that loses the prompt cache
        // anyway, the applied plan keeps rendering and the model is told of the change in notes.
        cortexkit_role_llm_runner::capabilities::PLAN_NOTES,
        // A versioned tool's calls carry its major (`tp2`); a call refused for a new major
        // raises `tool_changed`; a refresh can name providers to read afresh; and a run at a
        // prefix rebuild takes a same-major tool's current definition.
        cortexkit_role_llm_runner::capabilities::TOOL_VERSIONS,
        // Ordered sends can land beside tool results, as turn-scoped template text on a
        // confirmed route, at a running step boundary, or when an idle session starts.
        DELIVERY_ORDER_GROUP,
        cortexkit_role_llm_runner::capabilities::SENDER_SUCCESSION,
        // Client identity belongs to the display envelope, never to a model-visible message.
        cortexkit_role_llm_runner::capabilities::CLIENT_MESSAGE_ID,
        cortexkit_role_llm_runner::capabilities::MESSAGE_SENDERS,
        // A part number the model cites in a call resolves in the request that made the call
        // (`session.read {tag, call_key}`), from the numbers its tool batch's start recorded.
        cortexkit_role_llm_runner::capabilities::TAG_READ,
        cortexkit_role_llm_runner::capabilities::TAG_READ_HISTORY,
        // A session's cache lifetime and warming are its plan's `cache`, or a planless session's
        // creating send's, frozen per run whoever starts it.
        cortexkit_role_llm_runner::capabilities::CACHE_POLICY,
        cortexkit_role_llm_runner::capabilities::CACHE_TOOL_WAITS,
        cortexkit_role_llm_runner::capabilities::SEND_IDS,
        cortexkit_role_llm_runner::capabilities::STEP_EVENTS,
    ]
    .map(String::from)
    .to_vec();
    if broca_protocol::REPLY_METHOD_SERVED {
        let at = capabilities
            .iter()
            .position(|name| name == cortexkit_role_llm_runner::capabilities::TURN_END_WORD)
            .unwrap();
        capabilities.insert(
            at + 1,
            cortexkit_role_llm_runner::capabilities::REPLY_METHOD.into(),
        );
    }
    if broca_protocol::TURN_END_STAMP_SERVED {
        let at = capabilities
            .iter()
            .position(|name| name == cortexkit_role_llm_runner::capabilities::REPLY_METHOD)
            .unwrap();
        capabilities.insert(
            at + 1,
            cortexkit_role_llm_runner::capabilities::TURN_END_STAMP.into(),
        );
    }
    if broca_protocol::ANSWER_CHECK_SERVED {
        let at = capabilities
            .iter()
            .position(|name| name == cortexkit_role_llm_runner::capabilities::TURN_END_WORD)
            .unwrap();
        capabilities.insert(
            at + 1,
            cortexkit_role_llm_runner::capabilities::ANSWER_CHECK.into(),
        );
    }
    if broca_protocol::tool_routes_served() {
        let at = capabilities
            .iter()
            .position(|name| name == DELIVERY_ORDER_GROUP)
            .unwrap();
        capabilities.insert(
            at,
            cortexkit_role_llm_runner::capabilities::TOOL_ROUTES.into(),
        );
    }
    if broca_core::delivery_order::RIDES_V2_WRITER_ENABLED {
        // Historical envelope reads are supported before this build can record new notices.
        let at = capabilities
            .iter()
            .position(|name| name == cortexkit_role_llm_runner::capabilities::CALL_IDENTITY)
            .unwrap();
        capabilities.insert(at, cortexkit_role_llm_runner::capabilities::NOTICES.into());
        // The person's steer hands back a waiting call whose provider can, and that call's
        // final result reaches the session as a notice: the group needs `notices`, beside the
        // plans, ordered sends and message marks this runner always declares.
        let at = capabilities
            .iter()
            .position(|name| name == DELIVERY_ORDER_GROUP)
            .unwrap();
        capabilities.insert(
            at + 1,
            cortexkit_role_llm_runner::capabilities::CALL_YIELD.into(),
        );
        capabilities.insert(
            at + 2,
            cortexkit_role_llm_runner::capabilities::NOTICE_YIELD.into(),
        );
        capabilities.insert(
            at + 3,
            cortexkit_role_llm_runner::capabilities::HELD_RELEASE.into(),
        );
    }
    if broca_core::scope_admission::NOTICE_WITH_SPEAKS_FOR {
        // Admission reads the same constant: a notice may carry a speaker, and a speaker may
        // carry a display name, exactly when this group is declared.
        let at = capabilities
            .iter()
            .position(|name| name == cortexkit_role_llm_runner::capabilities::MESSAGE_MARKS)
            .unwrap();
        capabilities.insert(
            at + 1,
            cortexkit_role_llm_runner::capabilities::NOTICE_WITH_SPEAKS_FOR.into(),
        );
    }
    if broca_core::scope_admission::NOTICE_KEEP {
        // Admission reads the same constant: the session's scope owner may keep a notice that
        // carries the person's own words, and reads serve the mark. It follows the other
        // message-mark groups.
        let at = capabilities
            .iter()
            .rposition(|name| {
                name == cortexkit_role_llm_runner::capabilities::NOTICE_WITH_SPEAKS_FOR
                    || name == cortexkit_role_llm_runner::capabilities::MESSAGE_MARKS
            })
            .unwrap();
        capabilities.insert(
            at + 1,
            cortexkit_role_llm_runner::capabilities::NOTICE_KEEP.into(),
        );
    }
    if hook_writer {
        capabilities.push(cortexkit_role_llm_runner::capabilities::ORDERED_HOOK_PHASES.into());
        // A `post_tool` hook that reads a result's structured data gets it and may replace it.
        capabilities.push(cortexkit_role_llm_runner::capabilities::HOOK_STRUCTURED.into());
        // Every hook call names the plan in force at its step.
        capabilities.push(cortexkit_role_llm_runner::capabilities::HOOK_PLAN_ID.into());
        // A refreshed plan says which hooks there are from its acceptance on, and a run that is
        // going on loses at once what it takes away.
        capabilities.push(cortexkit_role_llm_runner::capabilities::HOOKS_AT_ACCEPTANCE.into());
        // A module that the person allowed may replace the text of their messages, and nothing
        // keeps what it took out.
        capabilities.push(cortexkit_role_llm_runner::capabilities::PRE_USER_REPLACE.into());
    }
    if retention_writer {
        capabilities.push(cortexkit_role_llm_runner::capabilities::RETENTION.into());
    }
    ops.push(cortexkit_role_llm_runner::ops::SESSION_ADOPT.into());
    capabilities.extend([
        cortexkit_role_llm_runner::capabilities::ADOPT.into(),
        cortexkit_role_llm_runner::capabilities::ADOPT_OPEN.into(),
        cortexkit_role_llm_runner::capabilities::ADOPT_IMPORT.into(),
        // A run whose session's scope has ended waits a minute for a later epoch, and then
        // ends with the error `scope_ended`.
        cortexkit_role_llm_runner::capabilities::SCOPE_END_WAIT.into(),
    ]);
    // The operation is bound to the destination on the compaction-runner route.
    ops.push(crate::head_import::OP_HARNESS_MOVE_LIST_PAGE.into());
    // Storage policies and `session.release` (llm-runner `session_retention`) delete sessions,
    // so they come with the retention writer, as `retention` (whole-session seconds) does.
    if retention_writer {
        capabilities.push(cortexkit_role_llm_runner::capabilities::SESSION_RETENTION.into());
        ops.push(cortexkit_role_llm_runner::ops::SESSION_RELEASE.into());
    }
    if broca_protocol::FORK_ANSWER_SERVED {
        // Served for heads kept in the session store (`broca_session_store`), where heads are
        // created.
        ops.extend(
            [
                cortexkit_role_llm_runner::ops::SESSION_FORK_PREPARE,
                cortexkit_role_llm_runner::ops::SESSION_FORK_ASK,
                cortexkit_role_llm_runner::ops::SESSION_FORK_END,
            ]
            .map(String::from),
        );
        capabilities.push(cortexkit_role_llm_runner::capabilities::FORK_ANSWER.into());
        // An ask's effort hint lowers the answer's effort only where the model keeps its cache
        // (`broca_provider::effort_change::answer_effort`).
        capabilities.push(cortexkit_role_llm_runner::capabilities::FORK_EFFORT.into());
    }
    // `session.send` takes `reasoning_mode: "persistent"` where the catalog states the served
    // model takes it (`broca_protocol::reasoning_mode`).
    capabilities.push(broca_protocol::reasoning_mode::CAPABILITY.into());
    let mut describe = cortexkit_role_llm_runner::describe::RoleDescribe::new(
        vec![Major {
            version: LLM_RUNNER_V1.into(),
            ops,
            stability: "alpha".into(),
        }],
        implementation_version,
    )
    .with_capabilities(capabilities)
    .with_delivery_order_modes(
        DELIVERY_MODES
            .iter()
            .map(|mode| mode.as_str().into())
            .collect(),
    )
    // A session's own capabilities come back on the reply to the send that admits (first
    // writes) the session, not from a separate `session.baseline` call.
    .with_session_capabilities_from("admission")
    .with_max_bytes(READ_DEFAULT_MAX_BYTES, READ_MAXIMUM_MAX_BYTES)
    // Once a steer's `Steered` record is durable broca delivers it: the running turn renders
    // it at its next step boundary (taking one more step if the turn would otherwise end), and
    // a turn that ends first leaves it in the transcript for the next episode. So a steer's
    // `delivered` receipt is either absent (not rendered yet) or final, never `pending` or
    // `unknown`.
    .with_steer_receipt(steer_receipt::GUARANTEED)
    .with_run_cancel(vec!["now".into(), "step_boundary".into()])
    // Every sign-in method broca knows takes its account from routing.
    .with_routed_accounts(vec![
        "oauth".into(),
        "chatgpt".into(),
        "apikey".into(),
        "antigravity".into(),
        "gateway".into(),
    ]);
    if broca_protocol::FORK_ANSWER_SERVED {
        describe = describe.with_fork_idle_s(broca_protocol::FORK_IDLE_S);
    }
    describe.step_events = Some(cortexkit_role_llm_runner::step_events::StepEvents::new(
        "per_attempt",
        "step_ref",
    ));
    if hook_writer {
        // Once a hook plane is installed the run loop calls every hook the role names:
        // `pre_user` on each user message before it is written, `pre_tool` and `post_tool`
        // around each tool call, `post_assistant` after each model reply. A plan composer adds
        // a step item only when every hook it subscribes to is listed, so a build without the
        // plane lists none and is never sent one.
        describe = describe.with_step_hooks(
            cortexkit_role_llm_runner::describe::step_hooks::KNOWN
                .iter()
                .copied(),
        );
    }
    if retention_writer {
        describe.retention = Some(cortexkit_role_llm_runner::describe::Retention::new(
            2_592_000, 3_600_000,
        ));
        // No `min_hold_days`: nothing reads a session after it is deleted (spend facts are not
        // session content and stay). A send may still omit its policy while starters switch to it.
        describe = describe.with_session_retention(
            cortexkit_role_llm_runner::describe::SessionRetention::new(
                crate::RETENTION_MAX_DAYS,
                crate::MAX_UNRELEASED_HOLD_MS,
                false,
            )
            .with_release_expect(),
        );
    }
    describe
        .capabilities
        .push(cortexkit_role_llm_runner::capabilities::SERVICE_TIER.into());
    describe = describe.with_service_tiers(service_tiers());
    let mut response = RoleDescribeResponse {
        role: describe,
        session_class: SessionClassCapability {
            backup_classes: vec!["head".into()],
        },
    };
    response
        .role
        .capabilities
        .push(cortexkit_role_llm_runner::capabilities::ATTACHMENTS.into());
    response
        .role
        .capabilities
        .push(cortexkit_role_llm_runner::capabilities::MEDIA_ONLY_SEND.into());
    response
        .role
        .capabilities
        .push(cortexkit_role_llm_runner::capabilities::MEDIA_REFS.into());
    response
        .role
        .capabilities
        .push(cortexkit_role_llm_runner::capabilities::TOOL_MEDIA_REFS.into());
    response.role.majors[0].ops.extend([
        "session.upload_begin".into(),
        "session.upload_append".into(),
        "session.upload_status".into(),
        "session.upload_commit".into(),
        cortexkit_role_llm_runner::ops::SESSION_MEDIA_READ.into(),
    ]);
    response
}

/// Step liveness always has a phase; live progress also carries Broca's diagnostic counters.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum ReportedStep {
    Live(broca_protocol::provider::InFlightStep),
    Phase(cortexkit_role_llm_runner::run::RunStatusStep),
}

/// Family support is an upper bound; admission also requires that model's priced mode.
fn service_tiers() -> cortexkit_role_llm_runner::service_tier::ServiceTiers {
    use cortexkit_role_llm_runner::service_tier::{Served, ServiceTier, Support};
    [
        (
            "openai.responses",
            vec![ServiceTier::Fast, ServiceTier::Ultrafast],
        ),
        (
            "openai.chatgpt_responses",
            vec![ServiceTier::Fast, ServiceTier::Ultrafast],
        ),
        (
            "openai.chat_completions",
            vec![ServiceTier::Fast, ServiceTier::Ultrafast],
        ),
        ("anthropic.messages", vec![ServiceTier::Fast]),
        ("google.generate_content", vec![ServiceTier::Fast]),
    ]
    .into_iter()
    .map(|(wire, levels)| (wire.into(), Support::new(levels, Served::Reported)))
    .collect()
}

/// A dropped ordered send is a terminal send state, not a request refusal: retries must
/// report the durable outcome without inviting the sender to submit the text again.
///
/// A `reason` comes with a send that ended `not_delivered` when its run was due. That run has a
/// status of its own, so the reply names it too: a queued submission is `sub-<run id>`.
///
/// An outcome of `finished` is a send of which a damaged session leaves unknown whether it was
/// delivered. The receipt says so, and no run is named, since none is known.
pub fn ordered_send_ended_reply(
    submission_id: &str,
    outcome: &str,
    reason: Option<&str>,
) -> cortexkit_role_llm_runner::send::SendReply {
    let reply =
        cortexkit_role_llm_runner::send::SendReply::new(outcome).with_submission_id(submission_id);
    if outcome == cortexkit_role_llm_runner::send::states::FINISHED {
        use cortexkit_role_llm_runner::send::{delivered_as, Delivered};
        return reply.with_delivered(Delivered::new(delivered_as::UNKNOWN));
    }
    let Some(reason) = reason else {
        return reply;
    };
    let reply = reply.with_reason(reason);
    match submission_id.strip_prefix("sub-") {
        Some(run_id) => reply.with_run_id(run_id),
        None => reply,
    }
}

/// A pre-start spending refusal can name a cause without changing the state or receipt.
pub fn ordered_send_ended_reply_with_cause(
    submission_id: &str,
    outcome: &str,
    reason: Option<&str>,
    cause: Option<&'static str>,
) -> impl Serialize {
    ordered_send_ended_reply_with_detail(submission_id, outcome, reason, cause, None)
}

/// A pre-start spending refusal may carry the budget answer instead of a cause.
pub fn ordered_send_ended_reply_with_detail(
    submission_id: &str,
    outcome: &str,
    reason: Option<&str>,
    cause: Option<&'static str>,
    detail: Option<&serde_json::Value>,
) -> impl Serialize {
    #[derive(Serialize)]
    struct Reply {
        #[serde(flatten)]
        send: cortexkit_role_llm_runner::send::SendReply,
        #[serde(skip_serializing_if = "Option::is_none")]
        detail: Option<serde_json::Value>,
    }
    Reply {
        send: ordered_send_ended_reply(submission_id, outcome, reason),
        detail: detail
            .cloned()
            .or_else(|| cause.map(|cause| serde_json::json!({"cause": cause}))),
    }
}

/// `session.baseline` params: none. Strict.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BaselineParams {}

/// What a session froze when it was admitted, and what has changed since.
///
/// A session admitted without a fetch plan has no fetched items and no composition: `items` is
/// empty and `composition_digest` absent, never a value computed some other way. One admitted
/// with a plan reports, from its frozen manifest, one item per provider that answered
/// (`{provider, item_digest}`, the provider's catalog digest), the optional items that did not
/// answer, and the admitted composition digest (excluding absent optional tool providers).
/// `tool_names` are the model-facing names of the
/// tools the session runs with. A runner declaring `session_change` states `rungs` in every
/// ready baseline, and `pending` and `effective` for its accepted and applied changes; both
/// generations stay 0 until a refresh is accepted.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BaselineWire {
    /// Each fetched plan item's frozen digests; always empty for a session admitted without a
    /// fetch plan.
    pub items: Vec<serde_json::Value>,
    /// Optional items recorded absent at admission: `{provider, kind, reason, provider_code?}`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub absent_items: Vec<serde_json::Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub composition_digest: Option<String>,
    pub tool_names: Vec<String>,
    pub accepted_generation: u64,
    pub applied_generation: u64,
    /// The pending change and its latest policy, when one is pending. Absent when none is.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pending: Option<cortexkit_role_llm_runner::baseline::PendingChange>,
    /// The latest applied change, absent while none applied.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub effective: Option<EffectiveBaselineWire>,
    /// The change-policy rungs this session supports, per surface. Present in every ready
    /// baseline on a runner declaring `session_change`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rungs: Option<cortexkit_role_llm_runner::baseline::Rungs>,
    /// What the session's frozen config declares about its prompt cache. Absent when unknown.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cache: Option<crate::CacheDeclarationWire>,
    #[serde(default, skip_serializing_if = "serde_json::Map::is_empty")]
    pub session_capabilities: serde_json::Map<String, serde_json::Value>,
}

/// The latest applied refresh, whose manifest can differ from the frozen prefix's manifest.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EffectiveBaselineWire {
    pub generation: u64,
    pub applied_by: String,
    pub manifest_digest: String,
    /// The applied manifest's composition, not its whole-manifest identity.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub composition_digest: Option<String>,
    /// Optional items absent from the applied manifest, in the same form as the prefix's
    /// `absent_items`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub absent_items: Vec<serde_json::Value>,
}

impl BaselineWire {
    /// The baseline of a session admitted without a fetch plan, running with `tool_names`.
    pub fn plan_less(
        tool_names: Vec<String>,
        rungs: cortexkit_role_llm_runner::baseline::Rungs,
    ) -> Self {
        Self {
            items: Vec::new(),
            absent_items: Vec::new(),
            composition_digest: None,
            tool_names,
            accepted_generation: 0,
            applied_generation: 0,
            pending: None,
            effective: None,
            rungs: Some(rungs),
            cache: None,
            session_capabilities: Default::default(),
        }
    }

    /// The baseline of a session admitted with a fetch plan.
    pub fn planned(
        items: Vec<serde_json::Value>,
        absent_items: Vec<serde_json::Value>,
        composition_digest: String,
        tool_names: Vec<String>,
        rungs: cortexkit_role_llm_runner::baseline::Rungs,
    ) -> Self {
        Self {
            items,
            absent_items,
            composition_digest: Some(composition_digest),
            tool_names,
            accepted_generation: 0,
            applied_generation: 0,
            pending: None,
            effective: None,
            rungs: Some(rungs),
            cache: None,
            session_capabilities: Default::default(),
        }
    }
}

/// `session.baseline`: `not_yet` before the session's first send was admitted, else `ready` with
/// the baseline.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BaselineReply {
    pub state: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub baseline: Option<BaselineWire>,
}

impl BaselineReply {
    pub fn not_yet() -> Self {
        Self {
            state: "not_yet".into(),
            baseline: None,
        }
    }

    pub fn ready(baseline: BaselineWire) -> Self {
        Self {
            state: "ready".into(),
            baseline: Some(baseline),
        }
    }
}

/// The reply to `session.send`: its state, and on the send that admitted the session (and every
/// retry of it under the same `send_id`) the session's baseline, read from the record that send
/// wrote.
///
/// A send that starts its own run carries `delivered: {as: "turn", ref: run_id}` once its start
/// is durable, whether it started immediately or drained from the queue.
/// A retry of a steer carries `delivered` once a model step has rendered the steered
/// message: `step` with the run it joined when that run rendered it, `turn` with a later run
/// when the joined run ended first and the next episode carried it. Absent means not rendered
/// yet, which on broca still means it will be (`role.describe` declares `steer_receipt:
/// guaranteed`). Pending sends and steers not yet rendered carry no receipt.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct SendReplyWire {
    #[serde(flatten)]
    pub result: crate::SendResult,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub baseline: Option<BaselineWire>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub delivered: Option<cortexkit_role_llm_runner::send::Delivered>,
    /// What holds this send before its run can start. Only included on a pending reply.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub send_awaits: Option<cortexkit_role_llm_runner::awaits::RunAwaits>,
}

/// The bytes `session.head`, `session.baseline` and the admitting `session.send` reply answered
/// with before they could carry prompt-cache facts. A reply that has no cache facts to report
/// must keep exactly these bytes.
#[cfg(test)]
mod pinned_reply_bytes {
    use super::*;
    use crate::scope_refusal_golden::assert_golden;
    use cortexkit_role_llm_runner::send::{delivered_as, Delivered};
    use sha2::{Digest, Sha256};

    #[test]
    fn native_call_attribution_bytes_stay_unchanged() {
        let native = SessionReadToolCall::new("call-1")
            .with_call_key("lineage:42")
            .with_dispatched_to("tool-provider");
        assert_eq!(
            serde_json::to_string(&native).unwrap(),
            r#"{"tool_call_id":"call-1","call_key":"lineage:42","dispatched_to":"tool-provider","indeterminate":false}"#,
        );
        let imported = native.with_call_carrier("thalamus-pi");
        assert_eq!(
            serde_json::to_value(imported).unwrap()["call_carrier"],
            "thalamus-pi",
        );
    }

    #[test]
    fn step_events_are_declared_with_or_without_optional_writers() {
        use cortexkit_role_llm_runner::{capabilities::STEP_EVENTS, describe::check_describe};
        for writers in [false, true] {
            let describe = broca_role_describe_with_writers("test", writers, writers, writers);
            let raw = serde_json::to_value(&describe).unwrap();
            check_describe(&raw).unwrap();
            assert_eq!(
                describe
                    .role
                    .capabilities
                    .iter()
                    .filter(|name| *name == STEP_EVENTS)
                    .count(),
                1
            );
            let vectors: serde_json::Value = serde_json::from_str(
                cortexkit_role_llm_runner::vectors::file("step-events.json").unwrap(),
            )
            .unwrap();
            assert_eq!(raw["step_events"], vectors["valid_policies"][0]);
        }
    }

    fn golden(file: &str) -> Vec<u8> {
        let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests/golden")
            .join(file);
        std::fs::read(&path)
            .unwrap_or_else(|error| panic!("read golden {}: {error}", path.display()))
    }

    #[test]
    fn session_head_bytes_are_pinned() {
        assert_golden(
            HeadResponse {
                service_tier: None,
                mode3: false,
                last_run_rich_ui: None,
                last_run_reply_method: None,
                plan_reply: None,
                last_run_spend_limit: None,
                model: None,
                model_change: None,
                fallback: None,
                usage: None,
                sender: None,
                incarnation: "00112233445566778899aabbccddeeff".into(),
                title: None,
                lineage_id: None,
                last_ordinal: Some(4),
                first_ordinal: Some(1),
                cut: None,
                history_version: 1,
                head: Some(CursorWire::new(12, 0)),
                last_run_state: Some(LastRunState {
                    awaits: None,
                    run_id: "run-1".into(),
                    state: "completed".into(),
                    reason: None,
                    resume_not_before_ms: None,
                }),
                waiting_send: None,
                updated_at: Some(1_790_000_000_000),
                cache: None,
                input: None,
                last_run_error: None,
                retention_policy: None,
                retention_state: None,
                released: None,
                sealed_formats: None,
            },
            "session_head.json",
            SESSION_HEAD_SHA256,
        );
    }

    /// `session.head` for a session whose newest send carried a title. A session with no title
    /// keeps exactly the bytes of `session_head.json`.
    #[test]
    fn session_head_with_a_title_bytes_are_pinned() {
        assert_golden(
            HeadResponse {
                service_tier: None,
                mode3: false,
                last_run_rich_ui: None,
                last_run_reply_method: None,
                plan_reply: None,
                last_run_spend_limit: None,
                model: None,
                model_change: None,
                fallback: None,
                usage: None,
                sender: None,
                incarnation: "00112233445566778899aabbccddeeff".into(),
                title: Some("Fix the login bug".into()),
                lineage_id: None,
                last_ordinal: Some(4),
                first_ordinal: Some(1),
                cut: None,
                history_version: 1,
                head: Some(CursorWire::new(12, 0)),
                last_run_state: Some(LastRunState {
                    awaits: None,
                    run_id: "run-1".into(),
                    state: "completed".into(),
                    reason: None,
                    resume_not_before_ms: None,
                }),
                waiting_send: None,
                updated_at: Some(1_790_000_000_000),
                cache: None,
                input: None,
                last_run_error: None,
                retention_policy: None,
                retention_state: None,
                released: None,
                sealed_formats: None,
            },
            "session_head.title.json",
            SESSION_HEAD_TITLE_SHA256,
        );
    }

    /// A released session's head, from its release until it is deleted (llm-runner
    /// `session_retention`): its policy, who set it, and when it was released and may be
    /// deleted.
    #[test]
    fn a_released_session_head_carries_its_release() {
        use cortexkit_role_llm_runner::session_retention::{
            Keep, Released, RetentionPolicy, RetentionSource, RetentionState,
        };
        let head = HeadResponse {
            incarnation: "00112233445566778899aabbccddeeff".into(),
            last_ordinal: Some(4),
            first_ordinal: Some(1),
            history_version: 1,
            head: Some(CursorWire::new(12, 0)),
            last_run_state: Some(LastRunState {
                awaits: None,
                run_id: "run-1".into(),
                state: "active".into(),
                reason: None,
                resume_not_before_ms: None,
            }),
            updated_at: Some(1_790_000_000_500),
            retention_policy: Some(RetentionPolicy::new(Keep::none(), 0, false, false)),
            retention_state: Some(RetentionState::new(RetentionSource::starter())),
            released: Some(Released::new(1_790_000_000_000, 1_790_000_000_500)),
            ..Default::default()
        };
        let bytes = serde_json::to_vec(&head).unwrap();
        let value: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(
            value["released"],
            serde_json::json!({"at_ms": 1_790_000_000_000_u64, "delete_after_ms": 1_790_000_000_500_u64})
        );
        assert_eq!(
            value["retention_state"],
            serde_json::json!({"source": "starter"})
        );
    }

    /// Written heads carry the required snapshot pair and one-based ordinal bounds.
    #[test]
    fn session_head_snapshot_members_are_pinned() {
        let head = HeadResponse {
            service_tier: None,
            mode3: false,
            last_run_rich_ui: None,
            last_run_reply_method: None,
            plan_reply: None,
            last_run_spend_limit: None,
            model: None,
            model_change: None,
            fallback: None,
            usage: None,
            sender: None,
            incarnation: "00112233445566778899aabbccddeeff".into(),
            title: None,
            lineage_id: None,
            last_ordinal: Some(4),
            first_ordinal: Some(1),
            cut: None,
            history_version: 1,
            head: Some(CursorWire::new(12, 0)),
            last_run_state: Some(LastRunState {
                awaits: None,
                run_id: "run-1".into(),
                state: "completed".into(),
                reason: None,
                resume_not_before_ms: None,
            }),
            waiting_send: None,
            updated_at: Some(1_790_000_000_000),
            cache: None,
            input: Some(head_input()),
            last_run_error: None,
            retention_policy: None,
            retention_state: None,
            released: None,
            sealed_formats: None,
        };
        assert_golden(
            head.clone(),
            "session_head.lineage.json",
            "8a8c4852b0c2330444aa8b58203db1ca3f64488a246a02b1e346d6e9fdc7af91",
        );
        let meta: cortexkit_role_llm_runner::read::HeadMeta =
            serde_json::from_value(serde_json::to_value(&head).unwrap()).unwrap();
        assert!(meta.snapshot_consistent(), "{meta:?}");
        assert_eq!(meta.first_ordinal, Some(1));
        assert_eq!(meta.history_version, 1);
        assert_eq!(
            meta.input.and_then(|input| input.carries_attachments()),
            Some(false)
        );
    }

    #[test]
    fn session_head_waiting_send_round_trips_with_head_meta() {
        use cortexkit_role_llm_runner::{
            awaits::{AwaitParty, RunAwaits},
            read::HeadMeta,
            run::RunReason,
            wait_for_account::WaitingSend,
        };

        let older = golden("session_head.lineage.json");
        let mut head: HeadResponse = serde_json::from_slice(&older).unwrap();
        assert!(head.waiting_send.is_none());
        assert_eq!(serde_json::to_vec(&head).unwrap(), older);
        head.title = Some("A native title".into());
        let mut awaits = RunAwaits::new(AwaitParty::Runner, 30);
        awaits.reason = Some(RunReason::AccountLimit);
        awaits.next_ms = Some(60);
        head.waiting_send = Some(Box::new(WaitingSend::new("caller-key", 20, awaits)));

        let bytes = serde_json::to_vec(&head).unwrap();
        assert_eq!(bytes, concat!(
            r#"{"last_ordinal":4,"first_ordinal":1,"history_version":1,"head":{"wal_seq":12,"sub_index":0},"#,
            r#""last_run_state":{"run_id":"run-1","state":"completed"},"#,
            r#""waiting_send":{"send_id":"caller-key","since_ms":20,"awaits":{"party":"runner","reason":"account_limit","since_ms":30,"next_ms":60}},"#,
            r#""updated_at":1790000000000,"title":"A native title","input":{"attachments":"no"},"#,
            r#""incarnation":"00112233445566778899aabbccddeeff"}"#,
        ).as_bytes());
        assert_eq!(
            serde_json::from_slice::<HeadResponse>(&bytes).unwrap(),
            head
        );
        let meta: HeadMeta = serde_json::from_slice(&bytes).unwrap();
        assert!(meta.snapshot_consistent());
        let mut shared: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(
            shared.as_object_mut().unwrap().remove("title"),
            Some(serde_json::json!("A native title"))
        );
        assert_eq!(serde_json::to_value(meta).unwrap(), shared);
    }

    fn sample_rungs() -> cortexkit_role_llm_runner::baseline::Rungs {
        let rungs = vec!["on_prefix_rebuild".into(), "immediately".into()];
        cortexkit_role_llm_runner::baseline::Rungs {
            tools: rungs.clone(),
            system_text: rungs,
        }
    }

    #[test]
    fn session_baseline_bytes_are_pinned() {
        assert_golden(
            BaselineReply::ready(BaselineWire::plan_less(vec!["read".into()], sample_rungs())),
            "session_baseline.ready.json",
            SESSION_BASELINE_SHA256,
        );
    }

    #[test]
    fn session_baseline_applied_refresh_bytes_are_pinned() {
        let mut baseline = BaselineWire::planned(
            vec![],
            vec![],
            "prefix-composition".into(),
            vec!["read".into()],
            sample_rungs(),
        );
        baseline.accepted_generation = 2;
        baseline.applied_generation = 2;
        baseline.effective = Some(EffectiveBaselineWire {
            generation: 2,
            applied_by: "append".into(),
            manifest_digest: "whole-manifest".into(),
            composition_digest: Some("applied-composition".into()),
            absent_items: vec![
                serde_json::json!({"provider":"optional","kind":"tool","reason":"timeout"}),
            ],
        });
        let reply = BaselineReply::ready(baseline);
        if std::env::var_os("BROCA_CAPTURE_SAMPLES").is_some() {
            println!(
                "BROCA_SAMPLE session_baseline.applied.json {}",
                serde_json::to_string(&reply).unwrap()
            );
        }
        assert_golden(
            reply,
            "session_baseline.applied.json",
            "f91fb9045d07ee70cb53ce9ad80d48d60b482ad9d5ee60fec0c411b82904c7cb",
        );
    }

    #[test]
    fn effective_baseline_without_optional_facts_keeps_legacy_bytes() {
        let legacy = r#"{"generation":1,"applied_by":"fold","manifest_digest":"manifest"}"#;
        let effective: EffectiveBaselineWire = serde_json::from_str(legacy).unwrap();
        assert!(effective.composition_digest.is_none());
        assert!(effective.absent_items.is_empty());
        assert_eq!(serde_json::to_string(&effective).unwrap(), legacy);
        let role: cortexkit_role_llm_runner::baseline::EffectiveBaseline =
            serde_json::from_str(legacy).unwrap();
        assert_eq!(serde_json::to_string(&role).unwrap(), legacy);
    }

    /// The reply to the send that admitted a session carries its baseline. The reply type is
    /// serialize-only, so its bytes are compared directly rather than round-tripped.
    #[test]
    fn admission_reply_bytes_are_pinned() {
        let reply = SendReplyWire {
            result: crate::SendResult::Active {
                run_id: "run-1".into(),
            },
            baseline: Some(BaselineWire::plan_less(vec!["read".into()], sample_rungs())),
            delivered: Some(Delivered::new(delivered_as::TURN).with_ref("run-1")),
            send_awaits: None,
        };
        let file = golden("send_reply.admission.json");
        assert_eq!(
            String::from_utf8(serde_json::to_vec(&reply).unwrap()).unwrap(),
            String::from_utf8(file.clone()).unwrap()
        );
        assert_eq!(
            format!("{:x}", Sha256::digest(&file)),
            ADMISSION_REPLY_SHA256,
            "golden file send_reply.admission.json changed"
        );
    }

    /// Compare a serialize-only reply's bytes with its golden file, and the file with its pinned
    /// digest, so regenerating the file to match a changed type fails until the digest is changed
    /// on purpose.
    fn assert_reply_bytes(reply: &SendReplyWire, file: &str, sha256: &str) {
        let golden = golden(file);
        assert_eq!(
            String::from_utf8(serde_json::to_vec(reply).unwrap()).unwrap(),
            String::from_utf8(golden.clone()).unwrap(),
            "serialized reply differs from {file}"
        );
        assert_eq!(
            format!("{:x}", Sha256::digest(&golden)),
            sha256,
            "golden file {file} changed"
        );
    }

    /// The `session.send` replies that carry no baseline: every state a send answers with. A
    /// member added to the reply later must leave these bytes unchanged whenever it is absent.
    #[test]
    fn send_reply_bytes_without_a_baseline_are_pinned() {
        let cases = [
            (
                crate::SendResult::Active {
                    run_id: "run-1".into(),
                },
                "send_reply.unreceipted.active.json",
                SEND_REPLY_ACTIVE_SHA256,
            ),
            (
                crate::SendResult::Finished {
                    run_id: "run-1".into(),
                    reason: broca_protocol::RunFinishReason::Completed.into(),
                },
                "send_reply.unreceipted.finished.json",
                SEND_REPLY_FINISHED_SHA256,
            ),
            (
                crate::SendResult::Pending {
                    submission_id: "sub-run-1".into(),
                },
                "send_reply.unreceipted.pending.json",
                SEND_REPLY_PENDING_SHA256,
            ),
        ];
        for (result, file, sha256) in cases {
            let reply = SendReplyWire {
                result,
                baseline: None,
                delivered: None,
                send_awaits: None,
            };
            assert_reply_bytes(&reply, file, sha256);
        }
    }

    /// A steer retry's reply with its delivery receipt: `step` and `turn` each carry a `ref`
    /// string (`run-1` and `run-2` here).
    #[test]
    fn send_reply_bytes_with_a_delivery_receipt_are_pinned() {
        let step = SendReplyWire {
            result: crate::SendResult::Active {
                run_id: "run-1".into(),
            },
            baseline: None,
            delivered: Some(Delivered::new(delivered_as::STEP).with_ref("run-1")),
            send_awaits: None,
        };
        assert_reply_bytes(
            &step,
            "send_reply.delivered_step.json",
            DELIVERED_STEP_SHA256,
        );
        let turn = SendReplyWire {
            result: crate::SendResult::Finished {
                run_id: "run-1".into(),
                reason: broca_protocol::RunFinishReason::Cancelled.into(),
            },
            baseline: None,
            delivered: Some(Delivered::new(delivered_as::TURN).with_ref("run-2")),
            send_awaits: None,
        };
        assert_reply_bytes(
            &turn,
            "send_reply.delivered_turn.json",
            DELIVERED_TURN_SHA256,
        );
    }

    /// Read the vectors shipped by the role crate, rather than requiring a commons checkout.
    fn role_vectors(file: &str) -> serde_json::Value {
        let contents = cortexkit_role_llm_runner::vectors::FILES
            .iter()
            .find_map(|(name, contents)| (*name == file).then_some(*contents))
            .unwrap_or_else(|| panic!("no published role vector {file}"));
        serde_json::from_str(contents).unwrap()
    }

    /// Every `session.send` reply vector broca can answer (no baseline, and no receipt state a
    /// guaranteed runner never gives) encodes from broca's reply type to exactly the vector, and
    /// decodes with the role's `SendReply` to the same value the vector does. That covers the
    /// `step` and `turn` receipts with a `ref`, the only receipts broca answers.
    #[test]
    fn send_reply_vectors_broca_can_answer_encode_as_the_role_decodes_them() {
        use cortexkit_role_llm_runner::send::SendReply;
        let vectors = role_vectors("send.json");
        let mut receipts = Vec::new();
        for case in vectors["replies"].as_array().unwrap() {
            let name = case["name"].as_str().unwrap();
            let vector = &case["reply"];
            let role: SendReply = serde_json::from_value(vector.clone()).unwrap();
            if role.baseline.is_some() {
                continue;
            }
            // A reply naming both a run and a submission is a hosted runner's: its send owns a
            // run before the host takes the turn. Broca never answers one: a queued send has a
            // submission and no run yet, and a send that starts or joins a run names only the run.
            if role.run_id.is_some() && role.submission_id.is_some() {
                continue;
            }
            // `not_delivered` is not a `SendResult`: `ordered_send_ended_reply` answers it for a
            // queued send whose run was due, and its own test checks the vectors for it. A send
            // refused before it was queued gets an error, and broca hands nothing to a host.
            if role.state == cortexkit_role_llm_runner::send::states::NOT_DELIVERED {
                continue;
            }
            let delivered = match &role.delivered {
                None => None,
                Some(d) if d.r#ref.is_some() && d.is_delivered() => Some(d.clone()),
                // `pending` is never answered by a guaranteed runner, and `unknown` only for a
                // queued send of a damaged session, by `ordered_send_ended_reply`. Broca always
                // gives a `ref` on a delivered receipt.
                Some(_) => continue,
            };
            if delivered.is_some() && role.run_id.is_none() {
                assert!(
                    serde_json::from_value::<crate::SendResult>(vector.clone()).is_err(),
                    "broca declares run_ops and must name the delivered run: {name}"
                );
                continue;
            }
            let result: crate::SendResult = serde_json::from_value(vector.clone())
                .unwrap_or_else(|error| panic!("{name}: {error}"));
            let reply = SendReplyWire {
                result,
                baseline: None,
                delivered: delivered.clone(),
                send_awaits: None,
            };
            let encoded = serde_json::to_value(&reply).unwrap();
            assert_eq!(&encoded, vector, "{name}");
            assert_eq!(
                serde_json::from_value::<SendReply>(encoded).unwrap(),
                role,
                "{name}"
            );
            if let Some(delivered) = delivered {
                receipts.push(delivered);
            }
        }
        // The vectors that make this test worth running: a delivered receipt of each kind broca
        // answers.
        for kind in [delivered_as::STEP, delivered_as::TURN] {
            assert!(
                receipts
                    .iter()
                    .any(|d: &Delivered| d.r#as == kind && d.r#ref.is_some()),
                "no {kind} vector with a ref"
            );
        }
    }

    /// A queued send that was not delivered answers the contract's recorded reply. Without a
    /// reason, the reply holds only the outcome and the submission, byte for byte.
    #[test]
    fn an_ended_queued_sends_reply_names_its_reason_only_when_it_has_one() {
        let vectors = role_vectors("catalog-withdrawn.json");
        let mut seen = 0;
        for case in vectors["runs"].as_array().unwrap() {
            let Some(expected) = case.get("send_status") else {
                continue;
            };
            seen += 1;
            // Broca names a queued submission after its run; the contract leaves both ids opaque.
            let mut expected = expected.clone();
            let submission = format!("sub-{}", expected["run_id"].as_str().unwrap());
            expected["submission_id"] = submission.as_str().into();
            let reply = crate::ordered_send_ended_reply(
                &submission,
                expected["state"].as_str().unwrap(),
                expected["reason"].as_str(),
            );
            assert_eq!(serde_json::to_value(&reply).unwrap(), expected);
        }
        assert_eq!(seen, 2);
        for outcome in ["superseded", "expired"] {
            assert_eq!(
                serde_json::to_string(&crate::ordered_send_ended_reply("sub-r1", outcome, None))
                    .unwrap(),
                format!(r#"{{"state":"{outcome}","submission_id":"sub-r1"}}"#)
            );
        }
    }

    /// A queued send of which nobody can tell whether it was delivered answers as the contract
    /// records it, beside its submission. Broca's own type reads that answer as what it is, not as
    /// a run that ended.
    #[test]
    fn a_send_of_unknown_delivery_answers_the_contracts_reply() {
        let vectors = role_vectors("send-status.json");
        let recorded = vectors["replies"]
            .as_array()
            .unwrap()
            .iter()
            .find(|case| case["name"] == UNKNOWN_DELIVERY)
            .unwrap();
        let mut expected = recorded["reply"].clone();
        expected["submission_id"] = "sub-r1".into();
        let reply = crate::ordered_send_ended_reply("sub-r1", "finished", None);
        let encoded = serde_json::to_value(&reply).unwrap();
        assert_eq!(encoded, expected);

        for (answer, submission) in [(&encoded, Some("sub-r1")), (&recorded["reply"], None)] {
            let read: crate::SendResult = serde_json::from_value(answer.clone()).unwrap();
            assert_eq!(
                read,
                crate::SendResult::DeliveryUnknown {
                    submission_id: submission.map(str::to_owned),
                    delivered: Delivered::new(delivered_as::UNKNOWN),
                }
            );
            assert_eq!(&serde_json::to_value(&read).unwrap(), answer);
        }
        // A finished reply that names no run and has no receipt of unknown delivery is refused.
        for malformed in [
            r#"{"state":"finished"}"#,
            r#"{"state":"finished","reason":"completed"}"#,
            r#"{"state":"finished","run_id":"run-1"}"#,
        ] {
            assert!(serde_json::from_str::<crate::SendResult>(malformed).is_err());
        }
    }

    const UNKNOWN_DELIVERY: &str = "delivery not confirmed, and the run it was handed to not known";

    /// broca's `role.describe` passes the role's consumer check, and states its steer receipt
    /// policy exactly as the role's canonical `guaranteed` vector spells it.
    #[test]
    fn role_describe_declares_a_guaranteed_steer_receipt_as_the_vectors_spell_it() {
        use cortexkit_role_llm_runner::describe::{check_describe, steer_receipt};
        let encoded = serde_json::to_value(broca_role_describe("0.0.0-golden")).unwrap();
        let checked = check_describe(&encoded).unwrap_or_else(|p| panic!("{encoded}: {p:?}"));
        assert_eq!(checked.steer_receipt(), steer_receipt::GUARANTEED);
        let vectors = role_vectors("role-describe.json");
        let guaranteed = vectors["canonical"]
            .as_array()
            .unwrap()
            .iter()
            .find(|case| case["name"] == "steer receipt guaranteed")
            .expect("the guaranteed steer receipt vector");
        assert_eq!(
            encoded["steer_receipt"],
            guaranteed["answer"]["steer_receipt"]
        );
    }

    #[test]
    fn role_describe_advertises_run_usage() {
        let encoded = serde_json::to_value(broca_role_describe("0.0.0-golden")).unwrap();
        cortexkit_role_llm_runner::describe::check_describe(&encoded)
            .unwrap_or_else(|error| panic!("{encoded}: {error:?}"));
        assert!(encoded["capabilities"]
            .as_array()
            .unwrap()
            .contains(&serde_json::json!(
                cortexkit_role_llm_runner::capabilities::RUN_USAGE
            )));
    }

    #[test]
    fn role_describe_advertises_held_calls_on_every_build() {
        for compaction_writer in [false, true] {
            let role = broca_role_describe_with_writers("test", compaction_writer, true, true);
            assert!(role.declares(cortexkit_role_llm_runner::capabilities::RUN_STATUS));
            assert!(role.declares(cortexkit_role_llm_runner::capabilities::HELD_CALLS));
        }
    }

    /// `role.describe` as this build answers it. The build identity is fixed here so a version
    /// bump does not move the pinned bytes.
    #[test]
    fn send_status_and_enforceable_run_parameters_are_declared() {
        use cortexkit_role_llm_runner::{capabilities, describe::check_describe};
        let encoded = serde_json::to_value(broca_role_describe("test")).unwrap();
        let role = check_describe(&encoded).unwrap();
        for op in [OP_SEND_STATUS, OP_SESSION_SEND_STATUS] {
            assert!(role.majors[0].ops.iter().any(|name| name == op), "{op}");
        }
        for group in [
            capabilities::SEND_STATUS,
            capabilities::MAX_STEPS,
            capabilities::MAX_OUTPUT_TOKENS,
            capabilities::TEMPERATURE,
            capabilities::NO_TOOLS,
        ] {
            assert!(role.declares(group), "{group}");
        }
    }

    #[test]
    fn role_describe_advertises_only_landing_delivery_order_modes() {
        let encoded = serde_json::to_value(broca_role_describe("test")).unwrap();
        assert_eq!(
            encoded["delivery_order_modes"],
            serde_json::json!(["tool_result", "turn_system", "steer", "idle_start"])
        );
    }

    #[test]
    fn role_describe_advertises_send_tool_reply_bound_on_every_build() {
        for describe in [
            broca_role_describe("test"),
            broca_role_describe_with_writers("test", true, true, true),
        ] {
            assert!(
                describe
                    .capabilities
                    .iter()
                    .any(|name| name == SEND_TOOL_REPLY_BOUND_CAPABILITY),
                "{:?}",
                describe.capabilities
            );
        }
        assert_eq!(SEND_TOOL_REPLY_BOUND_CAPABILITY, "send_tool_reply_bound");
    }

    #[test]
    fn adopted_runner_groups_leave_other_optional_groups_undeclared() {
        use cortexkit_role_llm_runner::capabilities::{
            ADMISSION_REPORTS, MEDIA_REFS, MESSAGE_MARKS, NOTICE_KEEP, NOTICE_WITH_SPEAKS_FOR,
            SEND_IDS,
        };
        for writer in [false, true] {
            let actual = broca_role_describe_with_writers("test", writer, writer, writer);
            let encoded = serde_json::to_value(&actual).unwrap();
            let checked = cortexkit_role_llm_runner::describe::check_describe(&encoded).unwrap();
            for group in [
                MESSAGE_MARKS,
                NOTICE_WITH_SPEAKS_FOR,
                NOTICE_KEEP,
                MEDIA_REFS,
                ADMISSION_REPORTS,
                SEND_IDS,
            ] {
                assert!(checked.declares(group), "{group}");
            }
            assert_eq!(
                checked.declares("fork_answer"),
                broca_protocol::FORK_ANSWER_SERVED
            );
            assert_eq!(
                checked.fork_idle_s,
                broca_protocol::FORK_ANSWER_SERVED.then_some(broca_protocol::FORK_IDLE_S)
            );
            assert!(checked.declares(cortexkit_role_llm_runner::capabilities::TAG_READ));
            assert!(checked.declares(cortexkit_role_llm_runner::capabilities::TAG_READ_HISTORY));
            assert!(checked.declares(cortexkit_role_llm_runner::capabilities::CACHE_POLICY));
            assert!(checked.declares(cortexkit_role_llm_runner::capabilities::PLAN_NOTES));
            // The person's steer hands calls back exactly when this build records notices.
            assert_eq!(
                checked.declares(cortexkit_role_llm_runner::capabilities::CALL_YIELD),
                broca_core::delivery_order::RIDES_V2_WRITER_ENABLED
            );
            assert!(checked.declares(cortexkit_role_llm_runner::capabilities::STOP_ALL));
            for group in ["history_intake", "restart_survival"] {
                assert!(!checked.declares(group), "{group}");
            }
        }
    }

    /// Writes reader samples for llm-runner 0.8.42 from the real serializers, when
    /// `BROCA_RUNNER_0842_SAMPLES` names a folder: the head of a run paused for an account limit
    /// as served before and after the head's resume time, an idle head, and `role.describe`.
    #[test]
    fn runner_0842_reader_samples() {
        let Some(dir) = std::env::var_os("BROCA_RUNNER_0842_SAMPLES") else {
            return;
        };
        let dir = std::path::PathBuf::from(dir);
        std::fs::create_dir_all(&dir).unwrap();
        let head = |state: &str, reason: Option<&str>, resume: Option<u64>| HeadResponse {
            history_version: 1,
            last_ordinal: Some(12),
            first_ordinal: Some(1),
            last_run_state: Some(LastRunState {
                awaits: None,
                run_id: "run-1".into(),
                state: state.into(),
                reason: reason.map(str::to_owned),
                resume_not_before_ms: resume,
            }),
            updated_at: Some(1_790_000_000_000),
            ..Default::default()
        };
        let write = |name: &str, bytes: Vec<u8>| std::fs::write(dir.join(name), bytes).unwrap();
        let paused = |resume| head("paused", Some("account_limit"), resume);
        write(
            "session-head-account-limit-before.json",
            serde_json::to_vec(&paused(None)).unwrap(),
        );
        write(
            "session-head-account-limit-after.json",
            serde_json::to_vec(&paused(Some(1_790_000_600_000))).unwrap(),
        );
        write(
            "session-head-completed.json",
            serde_json::to_vec(&head("completed", None, None)).unwrap(),
        );
        write(
            "role-describe-after.json",
            serde_json::to_vec(&broca_role_describe_with_writers(
                "0.0.0-writer-golden",
                true,
                true,
                true,
            ))
            .unwrap(),
        );
    }

    #[test]
    fn role_describe_bytes_are_pinned() {
        assert_golden(
            broca_role_describe_with_writers("0.0.0-writer-golden", true, true, true),
            "role_describe.json",
            ROLE_DESCRIBE_SHA256,
        );
    }

    #[test]
    fn role_describe_declares_cache_tool_waits() {
        use cortexkit_role_llm_runner::{capabilities, describe::check_describe};
        let value = serde_json::to_value(broca_role_describe("test")).unwrap();
        let describe = check_describe(&value).unwrap();
        assert!(describe.declares(capabilities::CACHE_POLICY));
        assert!(describe.declares(capabilities::CACHE_TOOL_WAITS));
    }

    /// Every build declares the word that only ends a turn, with the plan and plan-view groups
    /// it requires, so plan composers may send it to any broca.
    #[test]
    fn every_build_declares_turn_end_word() {
        use cortexkit_role_llm_runner::{capabilities, describe::check_describe};
        for describe in [
            broca_role_describe("test"),
            broca_role_describe_with_writers("test", true, true, true),
        ] {
            let checked = check_describe(&serde_json::to_value(describe).unwrap()).unwrap();
            assert!(checked.declares(capabilities::TURN_END_WORD));
        }
    }

    #[test]
    fn temperature_describe_serializer_sample() {
        let Some(dir) = std::env::var_os("BROCA_TEMPERATURE_SAMPLES") else {
            return;
        };
        let dir = std::path::PathBuf::from(dir);
        std::fs::create_dir_all(&dir).unwrap();
        let phase =
            std::env::var("BROCA_TEMPERATURE_SAMPLE_PHASE").unwrap_or_else(|_| "after".into());
        let describe = broca_role_describe_with_writers("0.0.0-writer-golden", true, true, true);
        std::fs::write(
            dir.join(format!("role-describe-{phase}.json")),
            serde_json::to_vec(&describe).unwrap(),
        )
        .unwrap();
    }

    #[test]
    fn run_tool_calls_group_and_operation_are_declared_together() {
        use cortexkit_role_llm_runner::describe::check_describe;

        let encoded = serde_json::to_value(broca_role_describe("0.0.0-run-tool-calls")).unwrap();
        check_describe(&encoded).unwrap_or_else(|error| panic!("{encoded}: {error:?}"));
        assert!(encoded["capabilities"]
            .as_array()
            .unwrap()
            .contains(&serde_json::json!(RUN_TOOL_CALLS_GROUP)));
        assert!(encoded["majors"][0]["ops"]
            .as_array()
            .unwrap()
            .contains(&serde_json::json!(OP_RUN_TOOL_CALLS)));
    }

    #[test]
    fn run_tool_calls_reply_bytes_are_pinned() {
        use cortexkit_role_llm_runner::tool_calls::{outcomes, RunToolCall, ToolCallsPage};

        let call = RunToolCall::new(
            "call-1",
            "write_file",
            serde_json::json!({"path":"report.txt"}),
            outcomes::SUCCEEDED,
            4,
        )
        .with_call_key("lineage-1:11")
        .with_result_bytes(32)
        .with_dispatched_to("tools");
        assert_golden(
            ToolCallsPage::new("run-1", vec![call]).with_next("cursor-2"),
            "run_tool_calls.page.json",
            RUN_TOOL_CALLS_PAGE_SHA256,
        );
    }

    #[test]
    fn reader_release_does_not_advertise_writer_groups() {
        assert_golden(
            broca_role_describe("0.0.0-reader-golden"),
            "role_describe_reader.json",
            "01ff4e44fce66ec4fe659c2380cfe217608a25ad36ffe761e4dd3b3923c7033c",
        );
    }

    #[test]
    fn notice_declaration_follows_the_envelope_writer_without_disabling_delivery_order() {
        let describe = broca_role_describe_with_writers("test", true, true, true);
        assert_eq!(
            describe
                .capabilities
                .iter()
                .any(|name| name == cortexkit_role_llm_runner::capabilities::NOTICES),
            broca_core::delivery_order::RIDES_V2_WRITER_ENABLED
        );
        assert!(describe
            .capabilities
            .iter()
            .any(|name| name == DELIVERY_ORDER_GROUP));
    }

    #[test]
    fn retention_declaration_follows_only_its_writer_switch() {
        use cortexkit_role_llm_runner::describe::check_describe;
        for compaction_writer in [false, true] {
            for retention_writer in [false, true] {
                let encoded = serde_json::to_value(broca_role_describe_with_writers(
                    "test",
                    compaction_writer,
                    retention_writer,
                    false,
                ))
                .unwrap();
                check_describe(&encoded).unwrap_or_else(|error| panic!("{error:?}"));
                assert_eq!(
                    encoded["capabilities"]
                        .as_array()
                        .unwrap()
                        .contains(&serde_json::json!("retention")),
                    retention_writer,
                    "the retention group and its limits must be declared together"
                );
                assert!(
                    encoded["majors"][0]["ops"]
                        .as_array()
                        .unwrap()
                        .contains(&serde_json::json!("run.status")),
                    "run status is served regardless of retention support"
                );
                if retention_writer {
                    assert_eq!(
                        encoded["retention"],
                        serde_json::json!({"max_seconds": 2592000, "delete_within_ms": 3600000})
                    );
                } else {
                    assert!(encoded.get("retention").is_none());
                }
            }
        }
    }

    #[test]
    fn retired_compaction_groups_are_not_advertised_with_the_writer_installed() {
        // llm-runner 0.8 retired the `compaction` and `model_view` groups: a compaction
        // provider finds broca through the `compaction-runner/v1` module role instead.
        use cortexkit_role_llm_runner::describe::check_describe;
        let encoded =
            serde_json::to_value(broca_role_describe_with_writers("test", true, false, false))
                .unwrap();
        check_describe(&encoded).unwrap_or_else(|error| panic!("{error:?}"));
        let capabilities = encoded["capabilities"].as_array().unwrap();
        assert!(!capabilities.contains(&serde_json::json!("compaction")));
        assert!(!capabilities.contains(&serde_json::json!("model_view")));
        assert!(!encoded["majors"][0]["ops"]
            .as_array()
            .unwrap()
            .contains(&serde_json::json!("compaction.ready")));
    }

    #[test]
    fn ordered_hook_phases_follow_only_the_installed_hook_writer() {
        use cortexkit_role_llm_runner::{
            capabilities::{
                HOOKS_AT_ACCEPTANCE, HOOK_PLAN_ID, ORDERED_HOOK_PHASES, PRE_USER_REPLACE,
            },
            describe::check_describe,
        };
        for compaction in [false, true] {
            for retention in [false, true] {
                for hooks in [false, true] {
                    let encoded = serde_json::to_value(broca_role_describe_with_writers(
                        "test", compaction, retention, hooks,
                    ))
                    .unwrap();
                    check_describe(&encoded).unwrap_or_else(|error| panic!("{error:?}"));
                    let caps = encoded["capabilities"].as_array().unwrap();
                    for group in [
                        ORDERED_HOOK_PHASES,
                        HOOK_PLAN_ID,
                        HOOKS_AT_ACCEPTANCE,
                        PRE_USER_REPLACE,
                    ] {
                        assert_eq!(caps.contains(&serde_json::json!(group)), hooks, "{group}");
                    }
                    // The hook call sites follow the same writer: all four, or the member is
                    // absent so a plan composer sends this runner no step items.
                    if hooks {
                        assert_eq!(
                            encoded["step_hooks"],
                            serde_json::json!([
                                "pre_user",
                                "pre_tool",
                                "post_tool",
                                "post_assistant"
                            ])
                        );
                    } else {
                        assert!(encoded.get("step_hooks").is_none(), "{encoded}");
                    }
                    assert!(!caps.contains(&serde_json::json!("compaction")));
                    assert!(!caps.contains(&serde_json::json!("model_view")));
                    assert!(!encoded["majors"][0]["ops"]
                        .as_array()
                        .unwrap()
                        .contains(&serde_json::json!("compaction.ready")));
                    assert_eq!(encoded.get("retention").is_some(), retention);
                }
            }
        }
    }

    /// `session.head` with the session's cache clock, and `session.baseline` with its cache
    /// declaration: the shapes a caller schedules warms from.
    #[test]
    fn cache_facts_on_head_and_baseline_are_pinned() {
        assert_golden(
            HeadResponse {
                service_tier: None,
                mode3: false,
                last_run_rich_ui: None,
                last_run_reply_method: None,
                plan_reply: None,
                last_run_spend_limit: None,
                model: None,
                model_change: None,
                fallback: None,
                usage: None,
                sender: None,
                incarnation: "00112233445566778899aabbccddeeff".into(),
                title: None,
                lineage_id: None,
                last_ordinal: Some(4),
                first_ordinal: Some(1),
                cut: None,
                history_version: 1,
                head: Some(CursorWire::new(12, 0)),
                last_run_state: Some(LastRunState {
                    awaits: None,
                    run_id: "run-1".into(),
                    state: "completed".into(),
                    reason: None,
                    resume_not_before_ms: None,
                }),
                updated_at: Some(1_790_000_000_000),
                cache: Some(crate::HeadCacheWire {
                    last_sent_at_ms: 1_790_000_000_000,
                    ttl_ms: Some(3_600_000),
                    expires_at_ms: Some(1_790_003_600_000),
                    prefix_tokens: None,
                    expiry_basis: crate::EXPIRY_BASIS_ESTIMATED.into(),
                }),
                waiting_send: None,
                input: None,
                last_run_error: None,
                retention_policy: None,
                retention_state: None,
                released: None,
                sealed_formats: None,
            },
            "session_head.cache.json",
            SESSION_HEAD_CACHE_SHA256,
        );
        let mut baseline = BaselineWire::plan_less(vec!["read".into()], sample_rungs());
        baseline.cache = Some(crate::CacheDeclarationWire {
            ttl_ms: Some(3_600_000),
            ttl_options_ms: vec![300_000, 3_600_000],
            read_refreshes_ttl: Some(true),
            warm: Some(crate::WARM_SUPPORTED.into()),
            basis: Some("requested".into()),
        });
        assert_golden(
            BaselineReply::ready(baseline),
            "session_baseline.cache.json",
            SESSION_BASELINE_CACHE_SHA256,
        );
    }

    const SESSION_HEAD_CACHE_SHA256: &str =
        "889e38341e781a06dbd65a9c4eb59155ca628238a4d41ed1aa207986fad64985";
    const SESSION_BASELINE_CACHE_SHA256: &str =
        "653da81354c090f96432d86dc52cc7a43f346b0eea6289dbff47a001778a54d6";
    const SESSION_HEAD_TITLE_SHA256: &str =
        "596b86b8f2ce89e99a82094677717c62d4fbdf7302523a92c668b46bebaca6ea";
    const SESSION_HEAD_SHA256: &str =
        "ca9502e1b2d457284d515de64d12895c64917d1e60fe1bb39e99d21a71ff6452";
    const SESSION_BASELINE_SHA256: &str =
        "e450a5b79e0b17af513f8c7c07a9be821e87134d03359e27e75c11e8282c7df1";
    const ADMISSION_REPLY_SHA256: &str =
        "76af081c1a9c9e99c35b4bef0d7c245dfa679f9577e0334049f1ca367a3c17b9";
    const SEND_REPLY_ACTIVE_SHA256: &str =
        "dc7a5ff7296e2da72633c6caaa9ed16fb23352c4b9cfedfa32c393d6a8943c60";
    const SEND_REPLY_FINISHED_SHA256: &str =
        "57d5acee4a551062183fc09c5e09292df58ab05ee4bdb8fbbc9b7412fa8afc86";
    const SEND_REPLY_PENDING_SHA256: &str =
        "64757351eb175035f70b80cb349f0ecc17f83549bd912d17a739a5351f628772";
    const ROLE_DESCRIBE_SHA256: &str =
        "d026c0c9f3fa3f00413d6db6d39c89ded8d2aa558a2eefc6b8ea6969882fdc08";
    const RUN_TOOL_CALLS_PAGE_SHA256: &str =
        "6978763bd48c30edffbf61a4b4a0966d7efdfc146b94023f4a36cca4bda0881d";
    const DELIVERED_STEP_SHA256: &str =
        "8dac9b0a27f22fd515c117b54d844f88b2a51947de5e4b7ac1b9eab626237aed";
    const DELIVERED_TURN_SHA256: &str =
        "e78ee6901194a60f3081074ad295982e08d64b11b574e7c837bc7dd4a15846c2";
}

#[test]
#[ignore = "requires BROCA_SEND_ID_SAMPLES output directory"]
fn send_id_describe_serializer_sample() {
    let root = std::env::var_os("BROCA_SEND_ID_SAMPLES").expect("sample output directory");
    let root = std::path::PathBuf::from(root);
    std::fs::create_dir_all(&root).unwrap();
    let describe = broca_role_describe(env!("CARGO_PKG_VERSION"));
    std::fs::write(
        root.join("role.describe.json"),
        serde_json::to_vec_pretty(&describe).unwrap(),
    )
    .unwrap();
}

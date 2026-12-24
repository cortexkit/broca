//! broca canonical wire contract.
//!
//! Two distinct schemas:
//!  - provider module → runner [`provider::ProviderControl`] (assembled control
//!    units) + [`display::DisplayEvent`] (lossy deltas).
//!  - runner → caller [`caller::ControlUnit`] (the OutputStream control units) +
//!    the same [`display::DisplayEvent`] passthrough.
//!
//! Canonical wire types in this crate contain only serde-serializable data, and the crate also
//! provides a standard-library-only diagnostic helper. The direct benchmark socket uses a
//! two-lane framing protocol inside a subc envelope; its frame codec is implemented in
//! `broca-replay`, while production code transports these payloads through the subc management
//! routes in `broca-module-serve`.
#![forbid(unsafe_code)]

/// Admission and execution share a 30 s ceiling so frozen hook budgets are executable.
pub const STEP_TRANSFORM_HOOK_CAP: u64 = 30_000;

/// Shared `session.read` reply-body budget: 3 MiB, before transport framing.
pub const READ_REPLY_MAX_BYTES: u64 = 3 * 1024 * 1024;

/// Count the exact bytes a value occupies as compact JSON without building a second body buffer.
/// Serialization failures return `u64::MAX`, which callers treat as over budget.
pub fn serialized_json_bytes(value: &impl serde::Serialize) -> u64 {
    struct Count(u64);
    impl std::io::Write for Count {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0 = self.0.saturating_add(bytes.len() as u64);
            Ok(bytes.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    let mut count = Count(0);
    serde_json::to_writer(&mut count, value).map_or(u64::MAX, |()| count.0)
}

pub mod anthropic_tool_schema;
pub mod approval;
pub mod auth_method;
pub mod caller;
pub mod caller_message;
pub mod canonical;
pub mod content;
mod diagnostic;
pub mod display;
pub mod error;
pub mod gateway;
pub mod ids;
pub mod json;
pub mod media_event;
pub mod media_limits;
pub mod provider;
pub mod reasoning_mode;
pub mod render_hash;
pub mod render_provenance;
pub mod request;
pub mod session;
pub mod session_change;
pub mod structured_output;
pub mod tags;
pub mod text;
pub mod tool_addition;
pub mod tool_name_alias;
pub mod tool_repetition;
pub mod tool_turn;
pub mod usage;
pub mod vault_wait;
pub mod wire_node;

#[cfg(test)]
mod media_tests;

// Convenience re-exports for the common wire surface.
pub use approval::{ApprovalRequest, ApprovalResponse};
pub use auth_method::AuthMethod;
pub use caller::{
    ControlUnit, OpenPauseReason, OpenRunFinishReason, OpenState, PauseReason, RunFinishReason,
};
pub use canonical::canonical_json_bytes;
pub use content::{
    bound_module_unavailable_detail, AssistantMessage, ContentBlock, EncryptedReasoningFormat,
    FinishReason, MediaKind, MediaMarkerReason, MediaRef, Message, Role, TextProviderFormat,
    TextProviderState, ToolCall, ToolOutput, ToolOutputPart, ToolResult,
    MODULE_UNAVAILABLE_DETAIL_MAX_BYTES, MODULE_UNAVAILABLE_RETRY_MAX_BYTES,
    TOOL_PLANE_UNAVAILABLE_MESSAGE, TOOL_PLANE_UNAVAILABLE_RETRY,
};
pub use cortexkit_role_budget as spend_budget;
pub use cortexkit_role_budget::SpendLimitReached;
pub use cortexkit_role_llm_runner::errors::ContextCeilingDetail;
pub use cortexkit_role_llm_runner::message_marks::{MessageMarks, SpeaksFor};
pub use cortexkit_role_llm_runner::rich_ui::RichUiStamp;
pub use cortexkit_role_llm_runner::run::BudgetExhaustedDetail;
pub use cortexkit_role_llm_runner::service_tier::ServiceTier as LogicalServiceTier;
pub use diagnostic::diag;
pub use display::DisplayEvent;
pub use error::{
    ErrorClass, OpenErrorClass, ProviderError, ACCOUNT_LIMIT_EXHAUSTED, BILLING_EXHAUSTED,
};
pub use ids::{BatchId, MessageId, RunId, StepId, StreamGen, SubmissionId, ToolCallId};
pub use provider::{
    AttemptAccountLimit, AttemptAccountObservation, AttemptModelRetired, AttemptOutcome,
    AttemptTierObservation, CredentialRefresh, InputTransformation, ModelAttempt, NormalizedEvent,
    ProviderControl, RATELIMIT_UNIFIED_HEADER_PREFIX,
};
pub use request::{
    AuthRequest, BudgetConfig, BudgetKind, BudgetNudge, CacheTail, CallOptions, Delivery,
    DeliveryMode, DeliveryOrder, ExecutionMode, GenerationConfig, ModelHandle, ResponseFormat,
    StepContext, StopCondition, SubmissionRequest, Tool, ToolChoice, ToolReply,
};
pub use session::{
    canonical_module, canonical_owner, other_module_name, same_module, same_owner_string,
    BindIdentity, BindPrincipal, BindScope, ParentState, ScopeKind, ScopeParent, SendScope,
    SessionScope, RENAMED_MODULES,
};
pub use usage::Usage;
pub mod run_events;
pub mod send_states;

#[cfg(all(feature = "test-attachments", not(debug_assertions)))]
compile_error!("test-attachments is a non-shipping feature");

/// Whether this build serves llm-runner `fork_answer` (`session.fork_prepare`, `fork_ask`,
/// `fork_end`). `role.describe` declares the group, and admission checks a plan's
/// `fork_callers`, exactly when it is set; without it the member stays uninterpreted.
pub const FORK_ANSWER_SERVED: bool = true;

/// Whether admission accepts `plan.reply_method` and discovery advertises that support.
pub const REPLY_METHOD_SERVED: bool = true;

/// Whether `session.read` says which model wrote each reply (`reply_model`), and with it the
/// package of a chat that moves. A reader of a package refuses a member that it doesn't know, so
/// this stays off until every runner reads the member. Taking it in and storing it is always on.
pub const REPLY_MODEL_SERVED: bool = false;

pub mod reply_method;

/// Whether admission accepts new plans with per-tool-item routing.
pub const TOOL_ROUTES_SERVED: bool = true;

#[cfg(all(debug_assertions, feature = "test-tool-routes"))]
static TEST_TOOL_ROUTES: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

/// The reader-first release leaves admission closed; debug conformance rigs can exercise it.
pub fn tool_routes_served() -> bool {
    #[cfg(all(debug_assertions, feature = "test-tool-routes"))]
    if TEST_TOOL_ROUTES.load(std::sync::atomic::Ordering::Relaxed)
        || std::env::var_os("BROCA_TEST_TOOL_ROUTES").is_some_and(|v| v == "1")
    {
        return true;
    }
    TOOL_ROUTES_SERVED
}

#[cfg(all(debug_assertions, feature = "test-tool-routes"))]
pub fn serve_tool_routes_for_test() {
    TEST_TOOL_ROUTES.store(true, std::sync::atomic::Ordering::Relaxed);
}

/// Whether this build serves `session.promote` (llm-runner `send_promote`), which moves a queued send
/// into the running turn. Everything about the operation follows it: the answer, `role.describe`, the
/// manifest and the client command. It is off for one release, the first that reads the record the
/// operation writes, so that a rollback from the build that serves it finds a reader.
pub const SEND_PROMOTE_SERVED: bool = false;

/// Whether `session.promote` is served. Debug conformance rigs can ask for it with
/// `BROCA_TEST_SEND_PROMOTE=1` before a release serves it.
pub fn send_promote_served() -> bool {
    #[cfg(all(debug_assertions, feature = "test-send-promote"))]
    if std::env::var_os("BROCA_TEST_SEND_PROMOTE").is_some_and(|v| v == "1") {
        return true;
    }
    SEND_PROMOTE_SERVED
}

/// `fork_idle_s`: how long a fork lives after its prepare or its last answered ask.
pub const FORK_IDLE_S: u64 = 600;

/// The original logical request, if explicitly recorded. An absent request stays absent.
pub fn frozen_requested_service_tier(render: &serde_json::Value) -> Option<&str> {
    render.get("service_tier_requested")?.as_str()
}

/// The explicitly recorded logical applied level. This is a stored fact, not a request check.
pub fn frozen_applied_service_tier(render: &serde_json::Value) -> Option<&str> {
    render.get("service_tier_applied")?.as_str()
}

/// Recover the applied level without consulting the current catalog. Preserve unfamiliar
/// stored levels; only renders without a recorded logical level use the old wire inference.
pub fn frozen_service_tier(render: &serde_json::Value) -> &str {
    if let Some(level) = frozen_applied_service_tier(render) {
        return level;
    }
    match render
        .get("service_tier")
        .and_then(serde_json::Value::as_str)
    {
        Some("ultrafast") => "ultrafast",
        Some("priority" | "fast") => "fast",
        _ if render.get("speed").and_then(serde_json::Value::as_str) == Some("fast") => "fast",
        // A route that serves the tier as a model of its own records the upstream mode it sent.
        _ if matches!(
            render.get("wire_mode").and_then(serde_json::Value::as_str),
            Some("fast" | "priority")
        ) =>
        {
            "fast"
        }
        _ => "standard",
    }
}

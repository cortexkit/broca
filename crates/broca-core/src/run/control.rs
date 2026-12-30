//! The controls a run is started with: signals to stop or cancel it, the planes it reaches
//! modules through, and what admission resolved for it. None of it is rendered into a request.

use std::sync::Arc;

use tokio_util::sync::CancellationToken;

use broca_protocol::ProviderError;

/// A pending refresh the executor can apply on a different wire family or wire model.
#[derive(Clone)]
pub struct NoteRouteApply {
    pub family: Option<String>,
    pub wire_model_id: Option<String>,
}

/// Cooperative run controls. Optional controls default to "off"; ordinary control-payload
/// emission defaults to "on" so existing callers retain the complete output stream.
#[derive(Clone)]
pub struct RunControl {
    /// Session-owned v2 state shared with compaction-runner pushed-view calls.
    pub compaction_session: Option<Arc<crate::compaction_v2::session::Session>>,
    /// Receives durable entry changes without putting v2 notices in the log.
    pub compaction_changes: Option<Arc<dyn crate::compaction_v2::session::Changes>>,
    /// The request handler supplies broca's recorded plan version only for a new log.
    /// Existing logs always take their mode from the first RunStarted.
    pub new_log_compaction_plan_version: Option<u32>,
    /// Attested input route, kept out of request rendering and admission identity.
    pub display_sent_by: Option<broca_protocol::BindPrincipal>,
    pub display_message_marks: Option<broca_protocol::MessageMarks>,
    /// The send's provider-account affinity on the store executor, kept out of model input.
    pub conversation_key: Option<String>,
    /// The session moved here from another computer and this is its first run since. Its
    /// account choice names the credential the session last ran on there (`warm_credential`),
    /// so routing can keep it on the account whose prompt cache already holds its prefix.
    pub moved_here: bool,
    /// Installed by the late-result runtime to rejoin durable waiting slots without re-dispatch.
    /// Absent by default: a reader or a caller retry cannot drive a provider-held run.
    pub provider_held_lifecycle: Option<Arc<dyn crate::tool_plane::ProviderHeldLifecycle>>,
    /// Cheap actor-owned status; never a durability or cancellation input.
    pub step_progress: Option<crate::provider::LiveStepProgress>,
    /// A count of the steers carrying the person's own messages into this run, kept by the
    /// session's actor. Each time it rises, the run asks the provider of each tool call it is
    /// waiting on to answer now with what the call has so far (`tool.yield`), so the model can
    /// read the person's message; the call's final result arrives later as a notice. Only calls
    /// whose provider declared it can do this are asked. `None` asks nothing.
    pub steer_yields: Option<crate::tool_plane::SteerYields>,
    /// Clock shared with the coordinator's expiry decisions, used for `RunStarted`,
    /// `RunFinished` and `RunPaused` timestamps. Unset uses the system clock.
    pub clock: Option<crate::Clock>,
    /// Operator consent frozen only when a fresh episode is admitted; resumes use its log policy.
    pub account_limit_pause: bool,
    /// Boot-loaded wait cap for new pauses. Committed pauses replay their recorded wake
    /// time without consulting configuration again.
    pub max_same_account_wait: crate::SameAccountWait,
    /// Immediate cancellation: abort the model stream and stop dispatch, closing the batch
    /// under the existing at-most-once rules before finishing `Cancelled`. `None` disables
    /// this signal.
    pub cancel: Option<CancellationToken>,
    /// Per-model-call timeout (the provider watchdog). Normal expiry closes Interrupted
    /// and releases the lease after writer shutdown. On a `broca-state/2` root (a staging
    /// format startup now refuses), a reservation sync failure takes precedence and fails the
    /// step with a log error instead; cancellation while awaiting permission releases the
    /// known-unsent reservation.
    /// This does not bound public run completion: a kernel sync that never returns keeps
    /// exclusive writer ownership and requires supervisor-level process recovery.
    /// `None` leaves the model-stream await unbounded.
    pub provider_call_timeout: Option<std::time::Duration>,
    /// Whether to emit ordinary payload-bearing control units (`AssistantMessage`, `ToolCall`,
    /// and `ToolResult`) on `out`. Direct loop consumers use these units, so this defaults to
    /// `true`. Module subscribers reconstruct the same units from the durable log projection and
    /// may disable this to avoid cloning payloads into an output channel that discards them.
    /// Lifecycle, pause, and error controls are never suppressed by this setting.
    pub emit_control_payloads: bool,
    /// Emit queue-ordered step positions for an actor's display drain. This is opt-in so
    /// direct loop consumers keep their existing bounded lifecycle-output flow.
    pub emit_display_context: bool,
    /// Pause the run for re-authentication IMMEDIATELY after admission, before any provider
    /// call. Set when the caller already knows — authoritatively, before the loop — that the
    /// credential needs re-auth (e.g. the credential vault returned `needs_reauth`: the
    /// refresh token is dead, so a provider call is doomed and would only waste a request).
    /// The run still durably ADMITS (writes `RunStarted`, so it's a real resumable run with a
    /// run id), then writes `RunPaused{AuthRequired}` carrying this error and returns —
    /// reusing the same durable-pause/resume-after-auth path a mid-run auth failure takes, so
    /// the run continues under the SAME run id once the user re-auths. `None` ⇒ never (the
    /// normal path; a credential problem that only the provider discovers still pauses
    /// mid-run via the Auth-class step failure). Off-by-default ⇒ byte-identical when unset.
    pub pause_for_auth_at_start: Option<ProviderError>,
    /// The auth-selection resolved for this execution. A fresh run freezes it into `RunStarted`;
    /// an auth-required resume compares it with the durable selection and records a separate
    /// off-render auth refreeze when it changed. Persisting the credential id keeps ordinary
    /// resumes on the same method, while persisting the vault account labels billing with the
    /// account that handled each segment. `None` means no vault token (for example, the mock
    /// path) and cannot produce an auth refreeze because there is no resolved selection to write.
    pub auth_selection: Option<broca_records::record::AuthSelection>,
    /// The model's context-window limit, resolved at admission from a caller override or the
    /// catalog. A fresh run freezes it onto `RunConfig.context_limit`; a resume ignores this
    /// and keeps the value already frozen in the log. `None` means neither source had one.
    pub admitted_context_limit: Option<u64>,
    /// Whether account admission resolved limits for this run.
    pub routed_limits: bool,
    /// Routing's own limits, when the caller's lowered what this run freezes (see
    /// [`broca_records::record::RouteLimits`]). Only a fresh run freezes them.
    pub route_limits: Option<broca_records::record::RouteLimits>,
    /// The catalog provider whose rows admission borrowed for a model whose provider the
    /// catalog doesn't carry (`RunConfig::served_provider`). A fresh run freezes it; a resume
    /// keeps the value already frozen.
    pub served_provider: Option<String>,
    /// The trust id of the model list admission took the run's settings from
    /// (`RunConfig::trust_id`), or `None` when that list has none. A fresh run freezes it; a
    /// resume keeps the value already frozen, never this one.
    pub trust_id: Option<String>,
    /// Admission identity bit for the optional tool surface. It is frozen in `RunConfig` but
    /// never supplied to a provider renderer.
    pub tools_were_omitted: bool,
    /// Whether the send leaves its run no tools by asking for none: it carried `tools: []`,
    /// or, on a session without a plan, it left its tools out and the session's latest run
    /// had been sent `tools: []` itself. A plan that offers no tools doesn't count. A
    /// persistent-reasoning send is refused for it (llm-runner `ReasoningModeProblem::ToolsDisabled`).
    pub send_disabled_tools: bool,
    /// The module's shutdown stop signal for this run, handed to the provider transport with
    /// each model step, so a graceful stop can collect the attempt in flight (see
    /// [`crate::ShutdownSeal`]). Deliberately separate from `cancel`: tripping it never makes
    /// the loop write `Cancelled`. For a run that seals a stopped run, it is the stopped run's
    /// seal, holding the attempt its transport handed over. `None` means nothing will ever seal
    /// this run from outside, and steps are driven exactly as without it.
    pub shutdown_seal: Option<crate::ShutdownSeal>,
    /// Where the run publishes the ordered display lane (llm-runner's `block_order`), for a
    /// session something subscribes to. `None` publishes no ordered lane.
    pub ordered_display: Option<Arc<dyn crate::output_events::OrderedDisplaySink>>,
    /// The module's request to stop, tripped when the process begins to shut down. From then on
    /// the run starts no new work: no next model step, and no tool call that has not been sent.
    /// Work already in flight is left to finish: a model response streaming in is read to its
    /// end and a tool call already sent runs to its result. The run then ends `Interrupted` at
    /// the next point where it would have started something, never `Cancelled`, which means a
    /// caller asked; a run whose step in flight turns out to be its last ends as it would have
    /// without the request. Deliberately separate from `cancel` and from `shutdown_seal`: a
    /// graceful stop cuts work in flight by tripping the seal and aborting the run task, this
    /// only refuses to start more. `None` means nothing asks this run to stop.
    pub stop_requested: Option<CancellationToken>,
    /// Stops starting model steps and tool batches and asks dispatched yield-capable tools
    /// to hand back without stopping admission or cutting short other calls.
    pub accepting_drain: Option<CancellationToken>,
    /// The frozen plan manifest of a session admitted with a fetch plan. A fresh episode
    /// records it on its `RunStarted`: the first episode freezes it there, and every later one
    /// repeats it so the episodes left after a log fold still carry it. A `RunStarted` carrying
    /// it is written as a gated frame that builds without `plan-manifest/v1` refuse to read.
    /// `None` for a session admitted without a plan, whose `RunStarted` any build reads.
    pub manifest: Option<Arc<broca_records::record::PlanManifest>>,
    /// The plan that a fresh run's hooks come from, when it isn't `manifest`: the newest one the
    /// session accepted, while the rest of it still waits. The run's start names it, so a resume
    /// has the same hooks. A resume ignores this one.
    pub hooks_manifest: Option<Arc<broca_records::record::PlanManifest>>,
    /// Replace the provider-view system text only after a recorded refresh applies. A
    /// difference between legacy transcript text and manifest metadata is not a refresh.
    pub manifest_system_override: bool,
    /// The pending plan change a fresh run applies by freezing `manifest`, with its baseline
    /// facts. The session store's run loop (`broca-session-loop`) records it in the batch of
    /// the run's start; this crate's log loop ignores it, because it works the application out
    /// again from the log.
    pub applies_refresh: Option<broca_protocol::session_change::AppliedChange>,
    /// What a fresh run tells the model about a change still pending under
    /// `notes_until_rebuild` (llm-runner `plan_notes`), which the session store's run loop
    /// records after the run's input in the batch of its start. `None` when the run delivers
    /// nothing new.
    pub plan_notes: Option<broca_protocol::session_change::NotesDelivery>,
    pub note_route: Option<NoteRouteApply>,
    /// Whether a fresh run starts at a prefix rebuild of its session, or applies a pending
    /// plan change: the points where it takes a versioned tool's same-major definition
    /// (llm-runner `tool_versions`). Not frozen: a run read back from its start has none.
    pub rebuild_point: bool,
    /// The module whose message starts a fresh run and that waits for its start, if one does.
    /// Nothing the run does before its start is durable may wait for that module. Not frozen.
    pub asked_by: Option<String>,
    /// The sender of a run paused for a sign-in sent it again, and that is why the run goes on.
    /// False when the runner looks by itself whether the sign-in is back.
    pub sender_retry: bool,
    /// Told the log position of a fresh run's `RunStarted` once it is durable, and of each
    /// provider attempt record as it is appended, so the caller can report them to the routing
    /// module that chooses provider accounts. `None` reports nothing; either way the loop writes
    /// the same records.
    pub account_reporter: Option<Arc<dyn crate::AccountReporter>>,
    /// Optional installed write-time hook adapter. A frozen transform plan cannot advance
    /// without it, including on resume.
    pub hook_plane: Option<Arc<dyn crate::HookPlane>>,
    /// Input transforms computed by the lineage actor. A queue drain carries its recorded
    /// final input here; core only renders and records it, never calls pre_user.
    pub input_hooks: Option<Box<broca_records::record::Hooks>>,
    /// An input hook or routing decision refused execution. Admission is durable before this
    /// terminal error is written; no model step or tool dispatch may follow it.
    pub pre_model_error: Option<ProviderError>,
    /// Optional driver that refreshes the provider's prompt cache during tool waits. The
    /// loop uses it only when this episode's keep_warm policy is auto.
    pub keep_warm: Option<Arc<dyn crate::keep_warm_wait::KeepWarmDriver>>,
    /// The connection to the session's compaction provider, over its daemon route, as the hook
    /// plane is to its step-transform provider.
    pub compaction_plane: Option<Arc<dyn crate::compaction::CompactionPlane>>,
    /// The budget for the compaction Setup call. Default uses COMPACTION_CALL_BUDGET_MS.
    pub compaction_config: crate::compaction::CompactionConfig,
    /// Views fetched from the session's compaction provider, offered at each step boundary.
    /// Absent, the session renders Setup's message and the views it already applied.
    pub compaction_views: Option<Arc<dyn crate::compaction::CompactionViews>>,
    #[cfg(feature = "test-clock")]
    pub test_compaction: Option<crate::compaction::test_control::Config>,
}

impl Default for RunControl {
    fn default() -> Self {
        Self {
            ordered_display: None,
            compaction_session: None,
            compaction_changes: None,
            new_log_compaction_plan_version: None,
            display_sent_by: None,
            display_message_marks: None,
            conversation_key: None,
            moved_here: false,
            provider_held_lifecycle: None,
            step_progress: None,
            steer_yields: None,
            clock: None,
            account_limit_pause: false,
            max_same_account_wait: crate::SameAccountWait::default(),
            cancel: None,
            compaction_plane: None,
            compaction_views: None,
            compaction_config: Default::default(),
            #[cfg(feature = "test-clock")]
            test_compaction: None,
            provider_call_timeout: None,
            emit_control_payloads: true,
            emit_display_context: false,
            pause_for_auth_at_start: None,
            auth_selection: None,
            admitted_context_limit: None,
            routed_limits: false,
            route_limits: None,
            served_provider: None,
            trust_id: None,
            tools_were_omitted: false,
            send_disabled_tools: false,
            shutdown_seal: None,
            stop_requested: None,
            accepting_drain: None,
            manifest: None,
            hooks_manifest: None,
            manifest_system_override: false,
            applies_refresh: None,
            plan_notes: None,
            note_route: None,
            rebuild_point: false,
            asked_by: None,
            sender_retry: false,
            account_reporter: None,
            keep_warm: None,
            hook_plane: None,
            input_hooks: None,
            pre_model_error: None,
        }
    }
}

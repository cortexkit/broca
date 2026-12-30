//! The driver: admit a run, then alternate model steps and tool batches until a decision ends
//! the run.
//!
//! Each phase reads fold state from the writer, calls one seam, and appends what happened:
//! - **Admit:** the run's setup parts, `SetupStub` when the setup changed, `RunStart` and the
//!   run's input, as one durable batch before any model call.
//! - **Step:** `StepStart`, the model call, then the assistant message and `StepEnd`.
//! - **Decide:** finish with no tool calls; stop before dispatch when a stop condition holds;
//!   otherwise dispatch.
//! - **Batch:** `BatchStart` and every call's intent as one durable batch, then dispatch, then
//!   every reply and outcome and `BatchEnd` as one durable batch.
//! - **Finish:** `RunEnd`, durable before the run reports its end.

use std::sync::Arc;

use broca_core::capability::ApprovalPolicy;
use broca_core::capability::ToolManifest;
use broca_core::compaction_v2::{between_runs::RunFacts, request::AfterApply};
use broca_core::delivery_order::{appended_text, choose_mode, Boundary};
use broca_core::output_events::OutputEvent;
use broca_core::provider::{Provider, StepRuntime};
use broca_core::stop_conditions::{limiting_stop_satisfied, stop_satisfied};
use broca_core::tool_plane::{
    BatchCtx, DispatchKey, DispatchRegistration, DispatchResult, ProviderHeldLifecycle,
    ProviderHeldRecorder, ProviderHeldReply, ToolPlane,
};
use broca_core::UncutResult;
use broca_protocol::approval::ApprovalResponse;
use broca_protocol::caller::{PauseReason, RunFinishReason};
use broca_protocol::content::{AssistantMessage, Message, Role, ToolCall, ToolOutput, ToolResult};
use broca_protocol::error::ProviderError;
use broca_protocol::provider::{ModelAttempt, NormalizedEvent, ProviderControl};
use broca_protocol::request::{
    CallOptions, ExecutionMode, ModelHandle, OnRestart, ResponseFormat, StepContext, StopCondition,
    Tool, ToolChoice,
};
use broca_protocol::request::{EpisodeRenderInput, RenderHistory};
use broca_protocol::tags::{clean_computed_into, render_tags_into, ComputedRules, TagRendering};
use broca_protocol::{
    BatchId, BindIdentity, FinishReason, GenerationConfig, RunId, StepId, ToolCallId, Usage,
};
use broca_protocol::{DeliveryMode, DeliveryOrder};
use broca_records::record::{ComputedTagRules, FrozenProviderDeclarations, NoDispatchReason};
use broca_session_store::codec::{Digest, Message as _};
use broca_session_store::fold::operations::{CallState, Operations, Resolution};
use broca_session_store::record::{
    Assistant, BatchEnd, BatchStart, CallOutcome, CancelPoint, CeilingDecided, Delivery,
    HarnessHeldResult, Input, Notice, PartKind, PartRef, Pause, Placement, Record, Redo,
    ResultAppend, Resumed, RunEnd, RunStart, SendEnded, SetupStub, StepEnd, StepStart, ToolHeld,
    ToolIntent, ToolOutcome, ToolReply,
};
use broca_session_store::session::SessionError;
use futures::channel::oneshot;
use futures::StreamExt as _;
use serde_json::{json, Value};
use sha2::{Digest as _, Sha256};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use crate::entries::{Placed, Tags};
use crate::parts::{canonical, Parts};
use crate::restart_timing::RestartTiming;
use crate::writer::Writer;

mod account_limit;
mod attempt;
pub(crate) use account_limit::run_selection;
use account_limit::{account_limit_of, account_limit_pause, waited_for_routing};
use attempt::{record_attempt, AttemptContext, RequestFacts};
mod block_order;
mod display;
use display::reset_live_display;
use display::restream;
mod warming;
pub(crate) use warming::Warming;
pub use warming::{warm_count, warm_spend};
mod close_out;
mod limits;
pub use close_out::{
    end_restart_resume_refused, end_run_with_error, end_run_with_error_and_interrupt_reason,
    open_run_facts, stale_sign_in_error, SIGN_IN_WAIT_LIMIT_MS,
};
use close_out::{
    end_with_error, finished, held_close_result, missing_sign_in_end, run_end, stale_sign_in_end,
    synced_closed, turn_close_out, turn_positions,
};
mod call_ready;
pub use call_ready::ModelCallReady;
mod call_plan;
use call_plan::{hook_plan, hook_runtime, plan_calls, CallPlan};
mod dispatch;
mod dispatch_records;
mod fallback_send;
mod frozen;
use dispatch_records::{terminal, terminal_with_reason};
mod client_fallback;
mod live_reply;
mod live_step;
mod mid_run;
mod offline_pause;
mod post_hooks;
pub use mid_run::{defers_reply_start, tests_mid_run_refresh};
use post_hooks::{output_saver, post_assistant, post_tool};
mod model_step;
pub(crate) use dispatch::Known;
use dispatch::{dispatch_all, entry_guard, known_calls, tool_open_guard, DispatchPlan, Dispatched};
use mid_run::{frozen_admission, resumed_admission};
use model_step::{incomplete_stream, model_step};
mod pause;
mod refused;
mod spend_limit;
use pause::{pause, restart_pause, sign_in_at_start, sign_in_refused, take_deposited};
pub mod plan_notes;
use plan_notes::{removed_tools, with_plan_system};
pub mod persistent;
mod resolved;
use resolved::{resolve, Resolved, Unanswered};
mod stopped_usage;
mod stops;
pub(crate) mod waiting_cut;
use stops::{
    append_end, closing_places, finish, finish_idle, hard_stop, name_resumed_from,
    pause_before_batch, recorded_stop, stop_resumed, stopped_batch, stopped_batch_in,
};
mod scope_end;
mod sealing;
pub use scope_end::only_ends;
use scope_end::{
    end_resumed, finish_scope_ended, is_stopping, leave_clock_calls, recorded_scope_end,
    scope_ended, scope_ended_record,
};
mod submit;
pub use sealing::{continues_after_cut, seal, RESTART_RESENDS};
use submit::{pending_submit, submitted, PendingSubmit};
mod send_facts;
mod served;
pub use send_facts::SendFacts;
use served::Served;
mod setup;
use setup::{store_setup, Setup};
mod ordered_sends;
mod start_config;
use ordered_sends::{
    ordered_sends, sends_at_boundary, tool_batch_deliveries, turn_system_input, OrderedSendsRead,
};
use start_config::differs_only_in_persona;
mod tag_numbering;
pub use start_config::{
    frozen_marker_order, run_config_members, run_config_of_run, run_config_of_start,
    run_frozen_facts, ConfigMembers, FrozenFacts, SetupParts,
};
use tag_numbering::number_runs;

/// The cache-marker placement a session's first run freezes (see
/// `broca_provider::cache_markers::plan_markers` and `admit::marker_order_for_next_run`).
pub const MARKER_ORDER_VERSION: u32 = 2;

/// What admission decided for a run. The loop freezes all of it into the run's start.
#[derive(Debug, Clone)]
pub struct Admission {
    pub run_id: String,
    pub model: ModelHandle,
    /// The messages this run adds to the conversation.
    pub input: Vec<Message>,
    /// The tools the run may call, in the order the model sees them. Shared with every other
    /// holder of the same setup part (see `crate::parts::shared`).
    pub tools: Arc<Vec<Tool>>,
    pub tool_choice: ToolChoice,
    pub generation: GenerationConfig,
    pub response_format: Arc<ResponseFormat>,
    pub provider_options: Value,
    /// The provider's frozen render config, opaque to the loop. Shared like `tools`: a run that
    /// changes its own copies it first.
    pub render_config: Arc<Value>,
    pub renderer_version: u32,
    /// Termination predicates, OR'd. Empty means no limit: the run goes on until the model
    /// stops, and broca never caps a run's steps on its own.
    pub stop_when: Vec<StopCondition>,
    /// The restart policy the run's send named, frozen on its start and kept in the send's
    /// identity. Nothing reads it to decide: every run a restart stops or cuts continues after
    /// the restart (see [`seal`]).
    pub on_restart: Option<OnRestart>,
    /// When the run was admitted and when its input was written.
    pub ts_ms: Option<u64>,
    pub written_at_ms: Option<u64>,
    /// The session's frozen plan manifest, for a session admitted with a fetch plan: the tools
    /// its providers answered with, its system text and the hooks it declares.
    pub manifest: Option<std::sync::Arc<broca_records::record::PlanManifest>>,
    /// The plan the run's hooks come from, when it isn't `manifest` (`RunControl::hooks_manifest`).
    pub hooks_manifest: Option<std::sync::Arc<broca_records::record::PlanManifest>>,
    /// Transport-only differences from the plan, frozen on this run rather than in shared
    /// setup parts. A resume reads these without consulting the provider again.
    pub transport: std::collections::BTreeMap<String, FrozenProviderDeclarations>,
    /// For a session on the current compaction contract, the system text every request renders
    /// above the conversation, which is never part of its transcript: the plan's system text for
    /// a planned run, otherwise the system messages the caller sent, or the previous run's when
    /// it sent none. [`run`] takes it out of `input`; a caller leaves it empty. Shared like
    /// `tools`.
    pub global_system: Arc<Vec<Message>>,
    /// The window the run's model may use, in tokens; compaction states its conditions from it,
    /// and a run on a plan with a compaction provider needs one.
    pub context_limit: Option<u64>,
    /// The limit the run's caller asked for, which a later steer inherits.
    pub asked_context_limit: Option<u64>,
    /// Compaction reserves the effective renderer cap when account admission resolved limits.
    pub routed_limits: bool,
    /// Routing's own limits, when the caller's hid them (`RunControl::route_limits`).
    pub route_limits: Option<broca_records::record::RouteLimits>,
    /// For a session's first run, this is the compaction plan version to start under, so it
    /// records and renders under the current compaction contract. `None` keeps the established
    /// layout. A later run keeps its session's layout regardless of this value.
    pub compaction_plan_version: Option<u32>,
    /// Whether the run froze part numbers into the model's view. A caller leaves it false: a new
    /// run takes it from its plan. A run read back from its start carries what the start froze.
    pub render_tags: bool,
    /// The tool-call budget the run freezes: reminders after so many tool calls, and the
    /// finalize reminder after which the run's last step has tools disabled. A budget with an
    /// input-token cap is refused for now.
    pub budget: Option<broca_protocol::request::BudgetConfig>,
    /// Whether the run keeps the prompt cache warm while it waits on tool calls. Absent is
    /// off.
    pub keep_warm: Option<broca_protocol::request::KeepWarm>,
    /// The provider account the run was admitted to, frozen so a resume uses the same one.
    pub auth_selection: Option<broca_records::record::AuthSelection>,
    /// Whether the run may pause on its own account when the provider says the account's limit
    /// is reached and resets soon, rather than end. Admission freezes this from the boot
    /// setting.
    pub account_limit_pause: bool,
    /// The routing decision the run was admitted under.
    pub route_decision_id: Option<String>,
    /// The provider and model the send asked routing to choose an account for, which a joining
    /// send must not change. Stored in the run's config members.
    pub account_route: Option<cortexkit_role_llm_runner::send::AccountRoute>,
    /// The catalog provider whose rows the run borrowed, for a model whose provider the catalog
    /// doesn't carry (`RunConfig::served_provider`). Stored in the run's config members, so a
    /// resume and the run's spend read it back and never resolve it again.
    pub served_provider: Option<String>,
    /// The trust id of the model list the run's settings were taken from (`RunConfig::trust_id`),
    /// `None` when that list has none. Stored in the run's config members beside its render
    /// config, so no request shows it. It only says which list that was. It gives no permission:
    /// whether a request may still use that list depends on the trust in force when it is sent.
    /// A resume, an account move and a fallback keep it, because the run's settings still come
    /// from that list.
    pub trust_id: Option<String>,
    /// The service tier the send asked for. The provider's frozen render config holds the tier
    /// requests are sent at; this is what the attempt records and compaction conditions name.
    pub service_tier: Option<broca_protocol::request::ServiceTier>,
    /// The reasoning variant the send asked for, which the compaction provider is told.
    pub variant: Option<String>,
    /// The workload class the send named.
    pub work_class: Option<String>,
    /// The session's context management mode, as admission resolved it.
    pub context_management: Option<broca_protocol::request::ContextManagement>,
    /// The turn directives the send named.
    pub directives: Option<Vec<broca_protocol::request::DirectiveName>>,
    /// Whether the send left its tools out, so the plan's or the session's apply.
    pub tools_were_omitted: bool,
    /// The cache marker order the run's requests are rendered with, frozen into its start. A
    /// session's first run takes the current order ([`MARKER_ORDER_VERSION`]). Every later run
    /// takes `admit::marker_order_for_next_run` of the order the session's previous run froze;
    /// a run read back from its start takes what the start froze.
    pub marker_order_version: Option<u32>,
    /// What the send said about itself. None of it changes a request; all of it is recorded
    /// on the run's start, where status, retries and reads find it.
    pub send: SendFacts,
    /// Set when something decided before the run that it must not reach the model: a
    /// `pre_user` input transform refused the run's input, or routing refused the caller's
    /// decision. The run's start is still written, so the send has a run to report, and the run
    /// then ends with this error before any step. Unlike every other
    /// field it isn't frozen into the start, and a run read back from its start has none.
    pub pre_model_error: Option<ProviderError>,
    /// The pending plan change this run applies by freezing its manifest, recorded after the
    /// run's input in the batch of its start. Like `pre_model_error`, a run read back from its
    /// start has none: the record that followed the start keeps it.
    pub applies_refresh: Option<broca_protocol::session_change::AppliedChange>,
    /// The notes the run delivers about a change pending under `notes_until_rebuild`; like
    /// `applies_refresh`, recorded in its start's batch and absent on a run read back.
    pub plan_notes: Option<broca_protocol::session_change::NotesDelivery>,
    /// Whether the run starts at a prefix rebuild of its session or applies a pending plan
    /// change, where it takes a versioned tool's current same-major definition (see
    /// `crate::plan::take_compatible_tools`). Not frozen: a run read back from its start reads
    /// false, and keeps the tools its start recorded.
    pub rebuild_point: bool,
    /// The module waiting for this run's start (`RunControl::asked_by`). Not frozen: a run read
    /// back from its start has none.
    pub asked_by: Option<String>,
    /// Whether the run is a head's turn (`RunRequest::head_turn`), which a continue request
    /// at a usage wall or sign-in loss tells routing. Not frozen: a run read back from its
    /// start reads false.
    pub head_turn: bool,
    pub(crate) mid_run: mid_run::State,
}

/// The seams a run calls. None of them is owned by the run.
pub struct Seams<'a, P, T> {
    pub provider: &'a P,
    pub tools: &'a T,
    /// The bind the session's tool calls are routed under.
    pub bind: BindIdentity,
    /// Where control and display events go, if anyone listens.
    pub out: Option<&'a mpsc::Sender<OutputEvent>>,
    /// Where the run publishes the ordered display lane (llm-runner's `block_order`), when
    /// anything subscribes to the session. Without it no ordered lane is published.
    pub ordered: Option<&'a dyn broca_core::output_events::OrderedDisplaySink>,
    /// Cancels the run now: a model step in flight stops and no further call is sent.
    pub cancel: CancellationToken,
    /// Asks the run to stop starting work because the runner is shutting down. Unlike
    /// `cancel`, it cuts no request in flight: the run stops at its next step boundary, where it
    /// pauses for the restart whatever restart policy its send named. A step still waiting for
    /// the compaction provider has sent nothing yet, so its run pauses at once.
    pub stop: CancellationToken,
    /// Stops new steps and batches and asks dispatched yield-capable calls to hand back.
    pub accepting_drain: Option<CancellationToken>,
    /// The late-result runtime's waiting slots for calls a provider holds. Without it a held
    /// call is never answered, and its run pauses.
    pub held: Option<&'a dyn ProviderHeldLifecycle>,
    /// Decides each valid call before it is sent: allow it, narrow its input, or deny it.
    pub approval: &'a dyn ApprovalPolicy,
    /// Calls the hooks a frozen plan declares. A run whose plan declares hooks refuses to start
    /// or resume without it.
    pub hook_plane: Option<Arc<dyn broca_core::hooks::HookPlane>>,
    /// Milliseconds since the epoch, for the times records carry.
    pub now_ms: &'a (dyn Fn() -> u64 + Sync),
    /// The session's address, given to the provider for its diagnostics only.
    pub session_address: Option<String>,
    /// The compaction provider's calls, for a run whose plan names one. Without it every call
    /// fails as unavailable.
    pub compaction_plane: Option<&'a dyn broca_core::CompactionPlane>,
    /// The session's compaction state, kept for the session's life by whoever owns the session.
    /// Without it a run starts from the session's log.
    pub compaction_session: Option<Arc<broca_core::compaction_v2::session::Session>>,
    /// Whether the run tells the session's compaction provider about the session's changes
    /// outside its own steps, at the points controlled by
    /// `RunControl::compaction_changes` (see [`crate::compaction::Changes`]). Without it the
    /// provider hears of them at the next step's notice.
    pub compaction_changes: bool,
    /// Sends the warms that keep the prompt cache alive while a run whose keep-warm is `auto`
    /// waits on tool calls. Without it no run warms.
    pub keep_warm: Option<Arc<dyn broca_core::keep_warm_wait::KeepWarmDriver<Admission>>>,
    /// The run's shutdown stop signal (`RunControl::shutdown_seal`), given to each model step so
    /// a graceful stop collects the attempt in flight; in a run sealing a stopped run, it holds
    /// that attempt's record for [`crate::seal`]. Without it a step gets keep-warm's seal, if any.
    pub shutdown_seal: Option<broca_core::ShutdownSeal>,
    /// Receives what the run saw about its provider account, for account routing: the run's
    /// start once it is durable, and each provider attempt as its record is appended.
    pub account_reports: Option<Arc<dyn AccountReports>>,
    /// The boot setting that bounds how long a run may wait on its own account after the
    /// provider says the account's limit is reached.
    pub max_same_account_wait: broca_core::SameAccountWait,
    /// The account routing gives the session now. A run paused on its account resumes only
    /// on the account it froze; `None` when the caller didn't route one.
    pub auth_selection: Option<broca_records::record::AuthSelection>,
    /// Where the run publishes its in-flight model step while the provider call runs: the
    /// session's owner serves it as an active run's `step`. It is cleared when the step's call
    /// ends. Never a durability input.
    pub step_progress: Option<broca_core::provider::LiveStepProgress>,
    /// What each model call waits for before the provider is asked to render and send it, such
    /// as the media its requests are rendered with while they are still being prepared. Each
    /// step waits for it before anything renders the step's request, its estimates included. A
    /// cancel during the wait ends the run cancelled, as a cancel during the call does.
    pub model_call_ready: Option<Arc<dyn ModelCallReady>>,
    /// The credential source requires sign-in before another model call. A held resume first
    /// syncs the results already supplied by its tool provider, then records the auth pause.
    pub pause_for_auth_at_start: Option<ProviderError>,
    /// Asks for another routed account at a usage wall or definite sign-in loss (see
    /// [`crate::account_move`]). Without it the run ends or pauses as before.
    pub account_continue: Option<&'a dyn crate::account_move::AccountContinue<P>>,
    /// The person's steers the session's owner counts while the run runs. A call waiting on a
    /// provider that can hand calls back (llm-runner `call_yield`) is asked to on each one.
    /// Without it no call is handed back for a steer.
    pub steer_yields: Option<broca_core::tool_plane::SteerYields>,
}

impl<'a, P, T> Seams<'a, P, T> {
    fn is_accepting_drain(&self) -> bool {
        self.accepting_drain
            .as_ref()
            .is_some_and(CancellationToken::is_cancelled)
    }

    /// These seams, with the run moved to another account: `provider` sends on it and
    /// `auth_selection` names it.
    fn moved_to<'b>(
        &'b self,
        provider: &'b P,
        auth_selection: broca_records::record::AuthSelection,
    ) -> Seams<'b, P, T> {
        Seams {
            ordered: self.ordered,
            steer_yields: self.steer_yields.clone(),
            provider,
            tools: self.tools,
            bind: self.bind.clone(),
            out: self.out,
            cancel: self.cancel.clone(),
            stop: self.stop.clone(),
            accepting_drain: self.accepting_drain.clone(),
            held: self.held,
            approval: self.approval,
            hook_plane: self.hook_plane.clone(),
            now_ms: self.now_ms,
            session_address: self.session_address.clone(),
            compaction_plane: self.compaction_plane,
            compaction_session: self.compaction_session.clone(),
            compaction_changes: self.compaction_changes,
            keep_warm: self.keep_warm.clone(),
            shutdown_seal: self.shutdown_seal.clone(),
            account_reports: self.account_reports.clone(),
            max_same_account_wait: self.max_same_account_wait,
            auth_selection: Some(auth_selection),
            step_progress: self.step_progress.clone(),
            model_call_ready: self.model_call_ready.clone(),
            // A sign-in the credential needed at the run's start was dealt with before any
            // step, so a move, which happens inside a step, has none to make.
            pause_for_auth_at_start: None,
            account_continue: self.account_continue,
        }
    }
}

/// The run loop's account reports. Each names the record it reports by `event_id`, the
/// session's id and the record's seq. The hooks must not block: a reporter queues the event
/// and returns. An attempt's record is appended without a barrier unless the attempt failed,
/// so a reporter that must only report durable records waits for the session's durable bound
/// to reach `seq`.
pub trait AccountReports: Send + Sync {
    /// A fresh run's start, at `seq`, is durable. Not called on a resume, which writes no
    /// start.
    fn run_started(&self, event_id: &str, seq: u64);
    /// A provider attempt's record was appended at `seq`.
    fn attempt_recorded(&self, event_id: &str, seq: u64, attempt: &ModelAttempt);
    /// The same, with the selection the attempt was sent under: the run's account now, which
    /// after a move at a quota wall is the account it moved to. A reporter that names the
    /// attempt's credential and account to routing takes them from here, so every attempt names
    /// the account that served it however the reports before it fared. The default forwards to
    /// [`Self::attempt_recorded`].
    fn attempt_recorded_on(
        &self,
        event_id: &str,
        seq: u64,
        attempt: &ModelAttempt,
        _selection: Option<&broca_records::record::AuthSelection>,
    ) {
        self.attempt_recorded(event_id, seq, attempt);
    }
    /// The run moved to the account `selection` names at a quota wall, and the record that
    /// says so, at `seq`, is durable. Reported once per move, before any attempt on that
    /// account. The default reports nothing.
    fn account_moved(
        &self,
        _event_id: &str,
        _seq: u64,
        _selection: &broca_records::record::AuthSelection,
    ) {
    }
}

/// The id an account report names a record by: the session's id and the record's seq.
fn event_id<W: Writer>(writer: &W, seq: u64) -> String {
    format!("{}:{seq}", writer.session_id())
}

/// How a run ended.
#[derive(Debug, Clone, PartialEq)]
pub struct Finished {
    pub reason: RunFinishReason,
    pub usage: Option<Usage>,
    pub retries_used: u32,
    /// Why the run paused, when it paused rather than ended. A paused run reports
    /// `Interrupted` as its reason and resumes as the same run.
    pub paused: Option<PauseReason>,
    /// In-memory routing outcome for scheduling this actor's next sign-in re-check.
    pub sign_in: Option<crate::account_move::SignInOutcome>,
}

#[derive(Debug)]
pub enum LoopError {
    Session(SessionError),
    Parts(String),
    FloorRead(String),
    /// A case this build of the loop doesn't handle yet.
    Unsupported(&'static str),
    /// The tool plane refused something the run can't go on without, such as registering a
    /// batch's call keys for late results.
    Tools(String),
    /// A rule in `broca_core::fresh_start` refused the run before anything was written: for
    /// example system text other than the session's, or a plan whose hooks can't run. So did a
    /// stored part of its setup that can't be read just now.
    Refused(broca_core::RunError),
}

mod entry;
pub use entry::{read_for_run, run};

/// Takes the system messages out of a run's input and decides the system text its requests
/// render, for a session on the current compaction contract, by
/// `broca_core::fresh_start::new_episode_globals`, given the previous run's text.
fn global_system<W: Writer>(
    writer: &W,
    parts: &dyn Parts,
    input: &mut Vec<Message>,
    admission: &Admission,
) -> Result<Vec<Message>, LoopError> {
    let previous = match writer
        .operations()
        .run
        .as_ref()
        .and_then(|run| run.start.as_ref())
        .and_then(|start| {
            start
                .setup
                .iter()
                .find(|part| part.kind == PartKind::GlobalSystem)
        }) {
        Some(part) => {
            Some(crate::parts::shared::<Vec<Message>, _>(parts, part).map_err(LoopError::Parts)?)
        }
        None => None,
    };
    broca_core::fresh_start::new_episode_globals(
        input,
        admission.manifest.as_deref(),
        previous.as_ref().map(|previous| previous.as_slice()),
    )
    .map_err(LoopError::Refused)
}

/// Continues the session's latest run from its last durable record, after a crash or a
/// restart. What happens next is what the operational fold says the run must do; a call that
/// may have run is never sent again.
///
/// Boxed for the same reason as [`run`]: a caller awaiting it in place keeps only a pointer on
/// its stack.
pub async fn resume<W, P, T>(
    writer: &mut W,
    parts: &dyn Parts,
    seams: &Seams<'_, P, T>,
) -> Result<Finished, LoopError>
where
    W: Writer,
    P: Provider,
    T: ToolPlane,
{
    Box::pin(resume_loop(writer, parts, seams)).await
}

/// The body of [`resume`], which boxes it.
async fn resume_loop<W, P, T>(
    writer: &mut W,
    parts: &dyn Parts,
    seams: &Seams<'_, P, T>,
) -> Result<Finished, LoopError>
where
    W: Writer,
    P: Provider,
    T: ToolPlane,
{
    if let Some(ended) = frozen::end_or_refuse(writer, parts, seams).await {
        return ended;
    }
    let timing = RestartTiming::from_run(&seams.bind, writer.operations().run.as_ref());
    let mut transport = crate::transport::Guard::for_run(writer, seams.provider, &seams.bind);
    if let Some(run) = writer.operations().run.as_ref() {
        let started = timing.start();
        let admission = frozen_admission(run, parts);
        timing.finish("frozen_run_config", started);
        let admission = admission?;
        timing
            .measure(
                "transport_cache_evidence",
                crate::transport::seed(
                    writer,
                    seams.provider,
                    seams
                        .auth_selection
                        .as_ref()
                        .map(broca_records::account_identity::evidence_account),
                    &admission.render_config,
                    (seams.now_ms)(),
                ),
            )
            .await?;
    }
    let unfinished = writer
        .operations()
        .run
        .as_ref()
        .is_some_and(|run| run.finished.is_none());
    let replay = match writer.operations().run.as_ref() {
        Some(run) if run.finished.is_none() => {
            timing
                .measure(
                    "mid_run_replay",
                    mid_run::read(writer, parts, &run.run_id, run.completed_steps + 1),
                )
                .await?
        }
        _ => Default::default(),
    };
    let finished = resume_run(writer, parts, seams, &replay, &timing).await?;
    // A resume that wrote the run's end is followed by a notice of the session's changes.
    if unfinished && finished.paused.is_none() {
        if let Some(Ok(admission)) = writer
            .operations()
            .run
            .as_ref()
            .map(|run| resumed_admission(run, parts, &replay))
        {
            tell_run_end(writer, parts, &admission, seams, None).await;
        }
    }
    transport.finished(&finished);
    Ok(finished)
}

/// [`resume`], up to the run's end or pause.
async fn resume_run<W, P, T>(
    writer: &mut W,
    parts: &dyn Parts,
    seams: &Seams<'_, P, T>,
    replay: &mid_run::Replay,
    timing: &RestartTiming,
) -> Result<Finished, LoopError>
where
    W: Writer,
    P: Provider,
    T: ToolPlane,
{
    refuse_first_protocol_compaction(writer)?;
    let run = writer
        .operations()
        .run
        .as_ref()
        .ok_or(LoopError::Unsupported("a session with no run to resume"))?;
    let started = timing.start();
    let admission = resumed_admission(run, parts, replay);
    timing.finish("replayed_run_config", started);
    let admission = admission?;
    refuse_unbuilt(&admission)?;
    if let Some(reason) = run.finished {
        return Ok(finished(writer, reason));
    }
    let resolution = run.resolution();
    let cancelling_held = seams.cancel.is_cancelled()
        && run
            .open_batch
            .as_ref()
            .is_some_and(|batch| batch.calls.iter().any(|call| call.held.is_some()));
    // Every record this resume writes goes through a writer that adds entry facts, including
    // the run ends written before anything is resumed below (a refused resume, a stale or
    // missing sign-in, a changed account): such an end closes the tool turn the run left open,
    // and the results message it places must carry its facts like any other, or reads of the
    // session refuse it.
    let runner = timing
        .measure(
            "runner_of_start",
            runner_of_start(writer, parts, &admission.run_id),
        )
        .await?;
    let contract = admission.compaction_plan_version.is_some();
    let mut placed = Placed::for_run(writer, &admission, contract, runner);
    let writer = &mut placed;
    // A cancel tripped before a paused run resumes ends it `Cancelled` before anything else a
    // resume does: nothing is refrozen, no resume is recorded, an account limit isn't waited
    // on, and no model is called. An interrupt queued behind a paused run ends it this way.
    if matches!(resolution, Resolution::Paused(_))
        && seams.cancel.is_cancelled()
        && !cancelling_held
    {
        return finish(writer, seams, &admission.run_id, RunFinishReason::Cancelled).await;
    }
    if matches!(
        resolution,
        Resolution::Resume | Resolution::Paused(PauseReason::Restart)
    ) && run_state(writer).cancel.is_none()
    {
        if let Some(done) = timing
            .measure(
                "finish_recorded_submit",
                submit::finish_recorded(writer, &admission, (seams.now_ms)(), Some(&resolution)),
            )
            .await?
        {
            return Ok(done);
        }
    }
    if only_ends(run_state(writer)) && !seams.cancel.is_cancelled() {
        return end_resumed(writer, parts, seams, &admission, &resolution).await;
    }
    let run_id = &admission.run_id;
    if matches!(resolution, Resolution::Paused(_)) && !cancelling_held {
        if let Some(finished) = call_ready::refused_resume_end(writer, seams, run_id).await? {
            return Ok(finished);
        }
    }
    let (spend_move, spend_admitted) = if resolution == Resolution::Paused(PauseReason::SpendLimit)
    {
        let wake = Box::pin(spend_limit::wake(writer, parts, seams, &admission)).await.unwrap_or_else(|error| {
            tracing::error!(target: "budget", run_id = %admission.run_id, ?error, "could not recheck the spend-limit pause; keeping the run paused");
            spend_limit::Wake::Waiting
        });
        match wake {
            _ if seams.cancel.is_cancelled() => {
                return finish(writer, seams, run_id, RunFinishReason::Cancelled).await
            }
            spend_limit::Wake::Waiting => {
                return Ok(Finished {
                    paused: Some(PauseReason::SpendLimit),
                    ..finished(writer, RunFinishReason::Interrupted)
                })
            }
            spend_limit::Wake::Replaced(pause) => {
                return pause::write_pause(writer, seams, *pause, None).await;
            }
            spend_limit::Wake::Ready(moved) => (moved, false),
            spend_limit::Wake::RoutingAdmitted => (None, true),
            spend_limit::Wake::Ended(end) => {
                return end_with_error(writer, seams, run_id, RunFinishReason::Error, &end).await;
            }
        }
    } else {
        if let Some(pause) = seams
            .account_continue
            .and_then(|accounts| accounts.spend_at_admission())
        {
            return spend_limit::park(writer, seams, &admission, Box::new(pause.clone()), None)
                .await;
        }
        (None, false)
    };
    if resolution == Resolution::Paused(PauseReason::AuthRequired) && !cancelling_held {
        if let Some(finished) = call_ready::refused_sign_in_end(writer, seams, run_id).await? {
            return Ok(finished);
        }
        if let Some(finished) = stale_sign_in_end(writer, seams, &admission).await? {
            return Ok(finished);
        }
    }
    if resolution == Resolution::Paused(PauseReason::AuthRequired)
        && seams
            .account_continue
            .is_some_and(|continuer| continuer.probe_only() && !continuer.probe_goes_on())
        && seams.pause_for_auth_at_start.is_none()
    {
        return Ok(Finished {
            paused: Some(PauseReason::AuthRequired),
            ..finished(writer, RunFinishReason::Interrupted)
        });
    }
    let mut sign_in = None;
    let mut sign_in_error = seams.pause_for_auth_at_start.clone();
    let account_ready = resolution == Resolution::Paused(PauseReason::AccountLimit)
        && account_limit_of(writer)?
            .is_some_and(|pause| (seams.now_ms)() >= pause.resume_not_before_ms);
    let may_ask = account_ready
        || (resolution == Resolution::Paused(PauseReason::AuthRequired)
            && seams
                .account_continue
                .is_some_and(|continuer| continuer.recheck_sign_in()));
    let moved = if spend_move.is_some() {
        spend_move
    } else if may_ask {
        if let Some(error) = &mut sign_in_error {
            let step_id = run_state(writer).completed_steps.saturating_add(1);
            let mut refused = sign_in_refused(writer, seams, &admission, error, step_id).await?;
            let at_wall = crate::account_move::signed_out(
                writer,
                parts,
                seams,
                &admission,
                step_id,
                error,
                &mut refused,
            )
            .await?;
            match at_wall {
                Some(crate::account_move::AtWall::Moved(moved)) => Some(moved),
                Some(crate::account_move::AtWall::Ended(end)) => {
                    return end_with_error(writer, seams, run_id, RunFinishReason::Error, &end)
                        .await;
                }
                Some(crate::account_move::AtWall::Stopped) if seams.cancel.is_cancelled() => {
                    return finish(writer, seams, run_id, RunFinishReason::Cancelled).await
                }
                at_wall => {
                    let now = (seams.now_ms)();
                    sign_in = crate::account_move::sign_in_outcome(at_wall, error, now);
                    None
                }
            }
        } else {
            None
        }
    } else {
        None
    };
    if moved.is_none()
        && !matches!(
            sign_in,
            Some(crate::account_move::SignInOutcome::Hold { .. })
        )
    {
        if let Some(finished) = missing_sign_in_end(
            writer,
            seams,
            &admission,
            &resolution,
            sign_in_error.as_ref(),
        )
        .await?
        {
            return Ok(finished);
        }
    }
    let moved_seams = moved
        .as_ref()
        .map(|moved| seams.moved_to(&moved.provider, moved.selection.clone()));
    let seams = moved_seams.as_ref().unwrap_or(seams);
    // A quota pause keeps the account so it can reuse its cached prompt after the reset.
    // That cache is unusable after sign-in loss, so a due pause may take an offered account
    // through the ordinary auth-resume move batch instead.
    let resolution = if account_ready && moved.is_some() {
        Resolution::Paused(PauseReason::AuthRequired)
    } else {
        resolution
    };
    // A run paused on its account's limit resumes on that same account, and only once the
    // account has reset. Until then nothing is written and the
    // run stays paused; on another account it ends interrupted, saying why.
    if resolution == Resolution::Paused(PauseReason::AccountLimit) && !cancelling_held {
        let frozen = admission.auth_selection.as_ref();
        if seams.pause_for_auth_at_start.is_none()
            && seams.auth_selection.as_ref().is_some_and(|current| {
                !broca_core::account_limit_pause::same_selection(current, frozen)
            })
        {
            let error = broca_core::account_limit_pause::selection_changed_error();
            return end_with_error(
                writer,
                seams,
                &admission.run_id,
                RunFinishReason::Interrupted,
                &error,
            )
            .await;
        }
        let ready = account_limit_of(writer)?
            .is_some_and(|pause| (seams.now_ms)() >= pause.resume_not_before_ms);
        if !ready {
            return Ok(Finished {
                paused: Some(PauseReason::AccountLimit),
                ..finished(writer, RunFinishReason::Interrupted)
            });
        }
    }
    // An unresolved sign-in pause stays parked without another resume record. A timed
    // account pause that is ready changes to sign-in before checking credential-bound config.
    if let Some(error) = sign_in_error.filter(|_| moved.is_none()) {
        if resolution == Resolution::Paused(PauseReason::AuthRequired) {
            return Ok(Finished {
                paused: Some(PauseReason::AuthRequired),
                sign_in,
                ..finished(writer, RunFinishReason::Interrupted)
            });
        }
        if resolution == Resolution::Paused(PauseReason::AccountLimit) {
            let mut finished = pause(
                writer,
                seams,
                &admission.run_id,
                PauseReason::AuthRequired,
                Some(error),
                None,
                None,
            )
            .await?;
            finished.sign_in = sign_in;
            return Ok(finished);
        }
    }
    // A resume that will call the provider again first confirms the provider still renders the
    // run's requests byte for byte. A changed renderer or render config would bust the prompt
    // cache or make the conversation invalid for the provider.
    // A run whose strict schema was downgraded froze that downgrade with its config (see
    // `frozen_admission`), but its provider is rebuilt from the config its start recorded,
    // which still asks for the strict schema. Downgrade the provider first, as a move to
    // another account does, so it renders, and is compared, as the run has rendered since.
    if run_state(writer).structured_downgraded {
        seams.provider.downgrade_structured_output();
    }
    let provider_config = crate::repetition::provider_config(&admission.render_config);
    let drift = match resolution {
        _ if cancelling_held || seams.pause_for_auth_at_start.is_some() => None,
        Resolution::Resume | Resolution::ProviderHeld(_) | Resolution::Paused(_) => {
            broca_core::provider_errors::render_identity_error(
                seams.provider,
                admission.renderer_version,
                &provider_config,
            )
        }
        Resolution::Idle(_) | Resolution::Interrupted(_) => None,
    };
    let mut refrozen = Vec::new();
    if let Resolution::Paused(reason) = resolution {
        let same_renderer = seams.provider.renderer_version() == admission.renderer_version;
        // A new account has none of the old one's cache, so its request can use a refrozen persona.
        let persona_follows_account = crate::account_move::resumed_persona_account_changed(
            if reason == PauseReason::SpendLimit && (moved.is_some() || spend_admitted) {
                PauseReason::AuthRequired
            } else {
                reason
            },
            seams.auth_selection.as_ref(),
            admission.auth_selection.as_ref(),
        ) && same_renderer
            && differs_only_in_persona(&seams.provider.render_config_blob(), &provider_config);
        let lowered_window = if let Some(moved) = &moved {
            moved.context_limit
        } else {
            seams
                .account_continue
                .and_then(|routing| routing.lowered_window_on_resume())
        }
        .filter(|_| seams.pause_for_auth_at_start.is_none());
        let limits_follow_account = admission.routed_limits
            && same_renderer
            && (seams
                .account_continue
                .is_some_and(|routing| routing.lowered_output_on_resume())
                || moved
                    .as_ref()
                    .and_then(|moved| moved.render.as_ref())
                    .is_some_and(|(version, config)| {
                        *version == admission.renderer_version
                            && *config == seams.provider.render_config_blob()
                    }))
            && seams.provider.render_config_blob()["max_output_tokens"]
                .as_u64()
                .zip(provider_config["max_output_tokens"].as_u64())
                .is_some_and(|(new, old)| new < old);
        if let Some(error) = &drift {
            // Before any provider call no request depends on the old config, so the run takes
            // the provider's current one; after a call, or when either config can't be read, the
            // run can't go on.
            if (run_state(writer).provider_call_started
                && !persona_follows_account
                && !limits_follow_account
                && !(same_renderer && lowered_window.is_some()))
                || error.provider_code.as_deref() == Some("frozen_render_config_unverifiable")
            {
                return end_with_error(
                    writer,
                    seams,
                    &admission.run_id,
                    RunFinishReason::Interrupted,
                    error,
                )
                .await;
            }
        }
        if drift.is_some() || lowered_window.is_some() {
            refrozen.push(Record::ConfigRefrozen(
                broca_session_store::record::ConfigRefrozen {
                    run_id: admission.run_id.clone(),
                    ts_ms: Some((seams.now_ms)()),
                    renderer_version: seams.provider.renderer_version(),
                    render_config: seams.provider.render_config_blob(),
                    context_limit: lowered_window,
                },
            ));
        }
        // A run resumed on another account than it froze, as routing gives it now, names that
        // one from here on; one paused on its account's limit has already ended above if the
        // account changed.
        if let Some(selection) = seams
            .auth_selection
            .as_ref()
            .filter(|_| seams.pause_for_auth_at_start.is_none())
            .filter(|_| reason != PauseReason::AccountLimit)
            .filter(|selection| Some(*selection) != admission.auth_selection.as_ref())
        {
            refrozen.push(Record::AuthRefrozen(
                broca_session_store::record::AuthRefrozen {
                    run_id: admission.run_id.clone(),
                    ts_ms: Some((seams.now_ms)()),
                    auth_selection: serde_json::to_value(selection)
                        .map_err(|e| LoopError::Parts(e.to_string()))?,
                },
            ));
        }
    }
    let drift = drift.filter(|_| !matches!(resolution, Resolution::Paused(_)));
    // Restart admission changes the resolution to Paused, not the decision at an already
    // recorded tool turn. Apply the same submit and repeat checks before dispatching it.
    let replay_tool_turn = matches!(
        resolution,
        Resolution::Resume | Resolution::Paused(PauseReason::Restart)
    );
    // A durable step that called `submit_result` may survive a crash before the barrier that
    // ends its run. Its calls are never sent on recovery: the run ends here exactly as the live
    // path would have ended it, and the resume redoes nothing.
    let submit = if replay_tool_turn {
        structured_of(&admission)
            .and_then(|frozen| pending_submit(writer, &frozen).map(|submit| (frozen, submit)))
    } else {
        None
    };
    let run_limit = if timing
        .measure("output_limit_replay", limits::resumed_output_limit(writer))
        .await?
    {
        Some(limits::RunLimit::Output)
    } else if timing
        .measure(
            "reasoning_deadline_replay",
            limits::resumed_reasoning_deadline(writer, &admission.render_config),
        )
        .await?
    {
        Some(limits::RunLimit::ReasoningDeadline)
    } else if replay_tool_turn && run_state(writer).open_batch.is_none() {
        limits::tool_loop(writer, planned_calls(writer).first())?.map(limits::RunLimit::ToolLoop)
    } else {
        None
    };
    let mut resumed = resumed_record(writer, &resolution);
    // A resume that ends the run instead of redoing anything records nothing to redo.
    if run_limit.is_some()
        || submit.is_some()
        || drift.is_some()
        || cancelling_held
        || recorded_stop(writer, &admission.stop_when).is_some()
    {
        resumed.redone.clear();
    }
    // A held call's provider may already have answered: the batch closes with what it holds,
    // sending nothing, and then the resume and the run's end are written.
    if let (Some(error), Resolution::ProviderHeld(_)) = (&drift, &resolution) {
        let mut error = error.clone();
        error.provider_code = Some("held_resume_refused".into());
        return close_interrupted(writer, seams, &admission, Some((&error, resumed))).await;
    }
    if resolution == Resolution::Paused(PauseReason::AuthRequired)
        && !refrozen.is_empty()
        && !cancelling_held
    {
        let run_id = &admission.run_id;
        if let Some(finished) = call_ready::refused_refreeze_end(writer, seams, run_id).await? {
            return Ok(finished);
        }
    }
    // The refreezes come first, durable with the resume, so nothing the resume does renders or
    // bills under the old config or account.
    let barrier = !refrozen.is_empty();
    let auth_position = refrozen
        .iter()
        .position(|record| matches!(record, Record::AuthRefrozen(_)));
    refrozen.push(Record::Resumed(resumed));
    let mut batch = Some(refrozen);
    let mut auth_seq = None;
    let started = timing.start();
    let appended = writer
        .append_with(
            &mut |_, _, first_seq| {
                let mut batch = batch.take().expect("one batch");
                auth_seq = auth_position.map(|position| first_seq + position as u64);
                name_resumed_from(&mut batch, first_seq);
                batch
            },
            barrier,
        )
        .await;
    timing.finish("append_resumed", started);
    appended?;
    if let Some(moved) = &moved {
        if let (Some(reports), Some(seq)) = (&seams.account_reports, auth_seq) {
            reports.account_moved(&event_id(writer, seq), seq, &moved.selection);
        }
        seams
            .account_continue
            .expect("prepared move")
            .adopted(&moved.selection);
    }
    let mut moved_transport = moved
        .as_ref()
        .map(|moved| crate::transport::Guard::bind(&moved.provider, &seams.bind));
    if let Some(error) = drift {
        return end_with_error(
            writer,
            seams,
            &admission.run_id,
            RunFinishReason::Interrupted,
            &error,
        )
        .await;
    }
    // The run continues under what this resume refroze.
    let admission = match writer.operations().run.as_ref() {
        Some(run) if barrier => resumed_admission(run, parts, replay)?,
        _ => admission,
    };
    if cancelling_held {
        return close_held_cancelled(writer, seams, &admission).await;
    }
    if let Some(limit) = run_limit {
        return limits::stop(writer, seams, &admission.run_id, limit).await;
    }
    if let Some((frozen, pending)) = submit {
        return submitted(writer, seams, &admission.run_id, &frozen, &pending).await;
    }
    if let Some(error) = seams.pause_for_auth_at_start.clone() {
        return sign_in_at_start(writer, parts, seams, &admission, None, error).await;
    }
    let compaction = compaction_ctx(writer, parts, &admission, seams, false, None).await?;
    let finished = match resolution {
        Resolution::Idle(reason) => finish_idle(writer, seams, &admission, reason).await,
        Resolution::Interrupted(_) => close_interrupted(writer, seams, &admission, None).await,
        // A held call's late result arrived: the run goes on from its open batch, taking saved
        // results or waiting on the provider rather than sending any held call again.
        Resolution::Resume
        | Resolution::ProviderHeld(_)
        | Resolution::Paused(
            PauseReason::AuthRequired
            | PauseReason::Restart
            | PauseReason::AccountLimit
            | PauseReason::SpendLimit,
        ) => {
            Box::pin(drive(
                writer,
                parts,
                &admission,
                seams,
                compaction.as_ref(),
                None,
                None,
            ))
            .await
        }
        Resolution::Paused(_) => Err(LoopError::Unsupported("a paused run")),
    }?;
    if let Some(ctx) = &compaction {
        let after_input = crate::repetition::after_input(&admission.render_config);
        waiting_cut::seal(writer, seams, ctx, after_input).await;
    }
    compaction_setup::leave_for_next_run(writer, seams, compaction);
    if let Some(transport) = &mut moved_transport {
        transport.finished(&finished);
    }
    Ok(finished)
}

/// The result a resume records for a call that was sent with no result recorded.
const OUTCOME_UNKNOWN: &str = "outcome_unknown: this tool call was sent, but no result was \
recorded before the run stopped, so it may or may not have run. It will not be sent again.";

/// The result a resume records for a planned call the crash stopped before it was sent.
const NOT_RUN_INTERRUPTED: &str =
    "tool not run: the run was interrupted before this call was dispatched";

/// Ends a run a crash left with calls that may have run: every call of the open batch gets a
/// result (unknown outcome if it was sent, not run if it wasn't, the provider-held close result
/// if a provider holds it), and the batch and the run's end are durable together. No call is
/// sent. Each provider still holding a call is asked to withdraw it once the end is durable.
///
/// A resume that refuses to go on passes the error the run ends with and its own record, which
/// is written after the batch closes and before the run's end.
async fn close_interrupted<W: Writer, P, T>(
    writer: &mut W,
    seams: &Seams<'_, P, T>,
    admission: &Admission,
    refused: Option<(&ProviderError, Resumed)>,
) -> Result<Finished, LoopError> {
    let run_id = admission.run_id.as_str();
    let ctx = held_batch_ctx(writer, seams, admission);
    let now = (seams.now_ms)();
    let (mut records, mut closed) =
        turn_close_out(writer, run_id, now, RunFinishReason::Interrupted);
    let saved = close_out::saved_held_call_keys(writer);
    let mut end = run_end(writer, run_id, RunFinishReason::Interrupted, now);
    if let Some((error, resumed)) = refused {
        if let Record::RunEnd(end) = &mut end {
            end.error = Some(
                serde_json::to_value(error)
                    .map_err(|e| LoopError::Parts(e.to_string()))?
                    .into(),
            );
        }
        records.push(Record::Resumed(resumed));
    }
    records.push(end);
    append_end(writer, run_id, records).await?;
    synced_closed(seams, ctx.as_ref(), &closed).await;
    closed.retain(|reply| !saved.contains(&reply.call_key));
    withdraw(seams, &closed).await;
    Ok(finished(writer, RunFinishReason::Interrupted))
}

/// Ends a run cancelled while a provider holds calls of its open batch, sending nothing. A
/// result a provider already deposited is that call's result: it is written and acknowledged
/// first ([`take_deposited`]). Each call still held then gets its close result, durable with
/// the batch's and the run's end; its slot is released and its provider asked to withdraw it.
/// Closing a held obligation needs neither a renderer nor model admission.
async fn close_held_cancelled<W: Writer, P, T: ToolPlane>(
    writer: &mut W,
    seams: &Seams<'_, P, T>,
    admission: &Admission,
) -> Result<Finished, LoopError> {
    take_deposited(writer, seams, admission).await?;
    finish_held_cancelled(writer, seams, admission).await
}

/// Writes the cancel terminal without taking any more answers from the batch.
async fn finish_held_cancelled<W: Writer, P, T>(
    writer: &mut W,
    seams: &Seams<'_, P, T>,
    admission: &Admission,
) -> Result<Finished, LoopError> {
    let ctx = held_batch_ctx(writer, seams, admission);
    let now = (seams.now_ms)();
    let (mut records, mut closed) =
        turn_close_out(writer, &admission.run_id, now, RunFinishReason::Cancelled);
    let saved = close_out::saved_held_call_keys(writer);
    records.push(run_end(
        writer,
        &admission.run_id,
        RunFinishReason::Cancelled,
        now,
    ));
    append_end(writer, &admission.run_id, records).await?;
    synced_closed(seams, ctx.as_ref(), &closed).await;
    closed.retain(|reply| !saved.contains(&reply.call_key));
    withdraw(seams, &closed).await;
    Ok(finished(writer, RunFinishReason::Cancelled))
}

/// The context of the run's open batch, as its held calls' lifecycle knows it.
fn held_batch_ctx<W: Writer, P, T>(
    writer: &W,
    seams: &Seams<'_, P, T>,
    admission: &Admission,
) -> Option<BatchCtx> {
    let batch = run_state(writer).open_batch.as_ref()?;
    Some(BatchCtx {
        batch_id: BatchId(batch.batch_id.clone()),
        bind: seams.bind.clone(),
        run_id: RunId(admission.run_id.clone()),
        scope: admission.send.scope.clone(),
        media_capture: writer.media(),
    })
}

/// An error result for call `id` saying `message`.
fn error_result(id: &ToolCallId, message: &str) -> ToolResult {
    ToolResult {
        tool_call_id: id.clone(),
        output: ToolOutput::error(message.to_string()),
        cut: None,
        provider_error_code: None,
        refused: false,
        is_error: true,
    }
}

/// The calls of the run's open tool turn that were never sent: all of them when the step's
/// batch never started, else those with no intent and no outcome. `None` without an open turn.
///
/// A call with an intent and no outcome never reaches this: the fold resolves such a run as
/// interrupted, and the resume closes it without sending anything. Leaving such calls out here
/// keeps this filter right on its own.
fn unsent_calls<W: Writer>(writer: &W) -> Option<Vec<ToolCall>> {
    let open = writer.conversation().open_tool_turn()?;
    let batch = run_state(writer).open_batch.as_ref();
    Some(
        turn_positions(open, batch)
            .into_iter()
            .filter(|(_, position)| {
                batch.is_none_or(|batch| {
                    matches!(
                        position.map(|position| batch.state(position)),
                        Some(
                            CallState::NotSent
                                | CallState::ProviderHeld
                                | CallState::HeldSuccessor
                                | CallState::Sleeping
                        )
                    )
                })
            })
            .map(|(call, _)| call.clone())
            .collect(),
    )
}

fn planned_calls<W: Writer>(writer: &W) -> Vec<ToolCall> {
    writer
        .conversation()
        .open_tool_turn()
        .map(|open| {
            open.content
                .iter()
                .filter_map(|block| match block {
                    broca_protocol::content::ContentBlock::ToolCall(call) => Some(call.clone()),
                    _ => None,
                })
                .collect()
        })
        .unwrap_or_default()
}

/// What a resume rebuilt, what it does again, and which calls it will never send again.
/// What a resume rebuilt, what it does again, and which calls it will never send again.
///
/// While a tool batch is open, its step's tool turn isn't complete: the counted messages stop
/// before the step's assistant message, and only the batch's unsent calls are done again; the
/// next model step follows the batch and isn't counted as done again.
fn resumed_record<W: Writer>(writer: &W, resolution: &Resolution) -> Resumed {
    let run = run_state(writer);
    let conversation = writer.conversation();
    let tool_results = run.open_batch.as_ref().map_or(0, |batch| {
        (0..batch.calls.len())
            .filter(|position| batch.state(*position) == CallState::Terminated)
            .count()
    });
    let mut messages = conversation.messages.len();
    if run.open_batch.is_some() && conversation.open_tool_turn().is_none() {
        // Every call answered: the turn's assistant message and its results are placed.
        messages = messages.saturating_sub(2);
    }
    let mut redone = Vec::new();
    if *resolution == Resolution::Resume {
        let unsent = unsent_calls(writer).unwrap_or_default();
        redone.extend(unsent.into_iter().map(|call| Redo {
            step_id: None,
            tool_call_id: Some(call.tool_call_id),
        }));
        if run.open_batch.is_none() && conversation.open_tool_turn().is_none() {
            // The next model step has no durable answer: it is asked for again.
            redone.push(Redo {
                step_id: Some(run.completed_steps + 1),
                tool_call_id: None,
            });
        }
    }
    Resumed {
        run_id: run.run_id.clone(),
        // Provisional: the append that writes the record names the seq it resumed from
        // (`name_resumed_from`).
        resumed_from_seq: writer.next_seq().saturating_sub(1),
        messages: messages as u64,
        model_steps: run.completed_steps,
        tool_results: tool_results as u64,
        redone,
        indeterminate: run.indeterminate(),
    }
}

fn decode<T: serde::de::DeserializeOwned>(value: Option<Value>) -> Result<Option<T>, LoopError> {
    value
        .map(serde_json::from_value)
        .transpose()
        .map_err(|e| LoopError::Parts(e.to_string()))
}

pub use setup::manifest_parts;

/// The plan manifest a run's start froze, rebuilt from the setup parts from its plan on and the
/// remainder its choices keep. `None` for a run admitted without a plan.
pub fn frozen_manifest(
    start: &broca_session_store::record::RunStart,
    parts: &dyn Parts,
) -> Result<Option<std::sync::Arc<broca_records::record::PlanManifest>>, LoopError> {
    broca_session_store::fold::operations::ManifestRef::of_start(start)
        .map(|manifest| stored_manifest(&manifest, parts))
        .transpose()
}

/// The plan manifest `manifest` references, rebuilt from its setup parts and the rest of its
/// members. Shared with every other holder of the same manifest (see `crate::parts::shared`),
/// and its tool list with every holder of its tools part.
pub fn stored_manifest(
    manifest: &broca_session_store::fold::operations::ManifestRef,
    parts: &dyn Parts,
) -> Result<std::sync::Arc<broca_records::record::PlanManifest>, LoopError> {
    let rebuild = || -> Result<broca_records::record::PlanManifest, String> {
        let mut members = match &manifest.rest {
            Some(Value::Object(rest)) => rest.clone(),
            _ => serde_json::Map::new(),
        };
        let mut fetches = Vec::new();
        let mut tools = None;
        for part in &manifest.parts {
            if part.kind == PartKind::Tools {
                // The tool list is the one every holder of the part shares. The member is
                // filled in once the rest of the manifest is read.
                tools = Some(crate::parts::shared_or::<Vec<Tool>, _>(parts, part, |e| {
                    format!("the frozen manifest: {e}")
                })?);
                members.insert("tools".into(), Value::Array(Vec::new()));
                continue;
            }
            let value = parts.get(part)?;
            match part.kind {
                PartKind::Plan | PartKind::RoutedPlan => {
                    setup::read_plan_part(&mut members, part.kind, value)?
                }
                PartKind::ProviderAnswer => fetches.push(value),
                PartKind::SystemText => {
                    members.insert("system_text".into(), value);
                }
                PartKind::Declarations => {
                    members.insert("declarations".into(), value);
                }
                _ => {}
            }
        }
        members.insert("fetches".into(), Value::Array(fetches));
        let mut rebuilt: broca_records::record::PlanManifest =
            serde_json::from_value(Value::Object(members))
                .map_err(|e| format!("the frozen manifest: {e}"))?;
        if let Some(tools) = tools {
            rebuilt.tools = tools;
        }
        Ok(rebuilt)
    };
    match parts.decoded() {
        Some(decoded) => decoded.get_or_decode_for_read(
            manifest_key(manifest),
            rebuild,
            broca_session_store::held::serde_heap_bytes,
        ),
        None => rebuild().map(std::sync::Arc::new),
    }
    .map_err(LoopError::Parts)
}

/// The key the manifest `manifest` references is shared under: its parts, in order, and the
/// rest of its members exactly as the record spells them.
fn manifest_key(manifest: &broca_session_store::fold::operations::ManifestRef) -> Digest {
    let rest = manifest
        .rest
        .as_ref()
        .map(|rest| serde_json::to_vec(rest).expect("a JSON value always serializes"))
        .unwrap_or_default();
    crate::parts::derived_key(
        "plan manifest",
        manifest.parts.iter().map(|part| (part.kind, &part.digest)),
        &rest,
    )
}

/// The system text a run on the current compaction contract renders from its plan manifest
/// (`broca_core::compaction_v2::systems::from_manifest`), shared by every run whose manifest
/// holds the same system text part. `reference` is the manifest's reference, `manifest` the
/// manifest it references.
fn manifest_system(
    reference: &broca_session_store::fold::operations::ManifestRef,
    manifest: &broca_records::record::PlanManifest,
    parts: &dyn Parts,
) -> Result<Arc<Vec<Message>>, LoopError> {
    let derive = || Ok(broca_core::compaction_v2::systems::from_manifest(manifest));
    let text = reference
        .parts
        .iter()
        .find(|part| part.kind == PartKind::SystemText);
    match (parts.decoded(), text) {
        (Some(decoded), Some(text)) => decoded
            .get_or_decode(
                crate::parts::derived_key(
                    "plan manifest system messages",
                    [(text.kind, &text.digest)],
                    &[],
                ),
                derive,
            )
            .map_err(LoopError::Parts),
        _ => derive().map(Arc::new).map_err(LoopError::Parts),
    }
}

/// Downgrades a run's strict schema in its render config
/// (`FrozenStructuredOutput::downgrade_render_config`). The config may be shared, so `make_mut`
/// gives the run a value of its own first: a copy while another holder keeps the shared one,
/// otherwise the value itself, which the decoded-part cache then no longer hands out. Every
/// other holder keeps the config as decoded.
pub(crate) fn downgrade_render_config(render_config: &mut Arc<Value>) {
    broca_protocol::structured_output::FrozenStructuredOutput::downgrade_render_config(
        Arc::make_mut(render_config),
    );
}

/// The admission a run's start froze: its model, settings, tools and system text, read back from
/// the setup parts the start names.
pub fn admission_of_start(
    start: &broca_session_store::record::RunStart,
    parts: &dyn Parts,
) -> Result<Admission, LoopError> {
    // Each part is read as the value every other holder of it shares.
    fn shared<T>(parts: &dyn Parts, part: Option<&PartRef>) -> Result<Option<Arc<T>>, LoopError>
    where
        T: serde::de::DeserializeOwned + Send + Sync + 'static,
    {
        part.map(|part| crate::parts::shared(parts, part).map_err(LoopError::Parts))
            .transpose()
    }
    let part = |kind: PartKind| start.setup.iter().find(|part| part.kind == kind);
    let config = start
        .run_choices
        .as_ref()
        .and_then(|choices| choices.get("config"))
        .cloned()
        .unwrap_or(Value::Null);
    let member = |key: &str| config.get(key).cloned();
    // Read once, where the system text first needs it, and then held.
    let manifest;
    Ok(Admission {
        run_id: start.run_id.clone(),
        model: start.model.clone(),
        input: Vec::new(),
        tools: shared(parts, part(PartKind::Tools))?.unwrap_or_default(),
        tool_choice: decode(member("tool_choice"))?.unwrap_or_default(),
        generation: decode(member("generation"))?.unwrap_or_default(),
        response_format: shared(parts, part(PartKind::ResponseFormat))?.unwrap_or_default(),
        provider_options: member("provider_options").unwrap_or(Value::Null),
        render_config: match shared(parts, part(PartKind::RenderConfig))? {
            Some(render_config) => start
                .render_config(render_config)
                .map_err(|error| LoopError::Parts(error.to_string()))?,
            None => Arc::new(Value::Null),
        },
        renderer_version: start.renderer_version,
        stop_when: decode(member("stop_when"))?.unwrap_or_default(),
        on_restart: decode(start.on_restart.clone())?,
        keep_warm: decode(start.keep_warm.clone())?,
        auth_selection: decode(start.auth_selection.clone())?,
        account_limit_pause: decode::<bool>(member("account_limit_pause"))?.unwrap_or(false),
        ts_ms: start.ts_ms,
        written_at_ms: start.written_at_ms,
        global_system: {
            let reference = broca_session_store::fold::operations::ManifestRef::of_start(start);
            manifest = reference
                .as_ref()
                .map(|reference| stored_manifest(reference, parts))
                .transpose()?;
            match (start.compaction_plan_version, &reference, &manifest) {
                (None, _, _) => Arc::default(),
                (Some(_), Some(reference), Some(manifest)) => {
                    manifest_system(reference, manifest, parts)?
                }
                (Some(_), _, _) => shared(parts, part(PartKind::GlobalSystem))?.unwrap_or_default(),
            }
        },
        compaction_plan_version: start.compaction_plan_version,
        context_limit: start.context_limit,
        asked_context_limit: start.asked_context_limit(),
        routed_limits: start.has_routed_limits(),
        route_limits: start.route_limits(),
        manifest,
        hooks_manifest: crate::plan::hooks_manifest(start, parts).map_err(LoopError::Parts)?,
        transport: decode(
            start
                .run_choices
                .as_ref()
                .and_then(|choices| choices.get("transport"))
                .cloned(),
        )?
        .unwrap_or_default(),
        render_tags: member("render_tags")
            .and_then(|value| value.as_bool())
            .unwrap_or(false),
        marker_order_version: frozen_marker_order(start),
        budget: decode::<broca_protocol::request::BudgetConfig>(member("budget"))?
            .filter(|budget| *budget != broca_protocol::request::BudgetConfig::default()),
        route_decision_id: start.route_decision_id.clone(),
        account_route: decode(member("account_route"))?,
        served_provider: spend_limit::recorded_provider(member("served_provider"))?,
        trust_id: decode(member("trust_id"))?,
        service_tier: decode(start.service_tier.clone().map(Value::String))?,
        variant: decode(member("variant"))?,
        work_class: decode(member("work_class"))?,
        context_management: decode(member("context_management"))?,
        directives: decode(member("turn_directives_v1"))?,
        tools_were_omitted: decode::<bool>(member("tools_were_omitted"))?.unwrap_or(false),
        send: SendFacts {
            submission_id: start.submission_id.clone(),
            send_id: start.send_id.clone(),
            request_identity_digest: start.request_identity_digest.clone(),
            title: start.title.clone(),
            session_class: start.session_class.clone(),
            retention_secs: start.retention_secs,
            // Its own record beside the start, which a start read back never writes again.
            retention_policy: None,
            principal: decode(start.principal.clone())?,
            sent_by: decode(
                start
                    .run_choices
                    .as_ref()
                    .and_then(|choices| choices.get("record"))
                    .and_then(|record| record.get("sent_by"))
                    .cloned(),
            )?,
            scope: decode(start.scope.clone())?,
            hooks: decode(start.hooks.clone())?,
            message_marks: decode(start.message_marks.clone())?,
        },
        pre_model_error: None,
        applies_refresh: None,
        plan_notes: None,
        rebuild_point: false,
        asked_by: None,
        head_turn: false,
        mid_run: Default::default(),
    })
}

/// A session compacted under the first compaction protocol keeps rendering under that protocol's
/// last view; the run loop refuses it rather than send different bytes.
fn refuse_first_protocol_compaction<W: Writer>(writer: &W) -> Result<(), LoopError> {
    if writer.conversation().first_protocol_compaction
        || writer.operations().first_protocol_compaction
    {
        return Err(LoopError::Unsupported(
            "a session compacted under the first compaction protocol",
        ));
    }
    Ok(())
}

/// Refuses, by name, a run that needs a part of the run loop not built yet, rather than running
/// it without that part: an input-token budget (no live session has one), or the client-side
/// refusal fallback. Each is read from what the run froze.
fn refuse_unbuilt(admission: &Admission) -> Result<(), LoopError> {
    if admission
        .budget
        .as_ref()
        .is_some_and(|budget| budget.max_input_tokens.is_some())
    {
        return Err(LoopError::Unsupported("a run with an input-token budget"));
    }
    Ok(())
}

/// The part-number rules a window run froze, and where its messages start in the window.
pub(crate) struct RunTagRules {
    start: usize,
    rules: Option<ComputedRules>,
    computed: Option<ComputedTagRules>,
}

/// Each window run's frozen part-number rules, read from its start record: whether it renders
/// numbers, the number it continues after, and its render config, combined by `rules_for`,
/// which numbers the run's messages. A run's start is read once for the open session (see
/// `run_facts`); the render config and the run's place in the prompt are read from `episodes`
/// at every call.
async fn run_tag_rules<W: Writer>(
    writer: &W,
    parts: &dyn Parts,
    episodes: &[EpisodeRenderInput],
    facts: &RunFacts,
) -> Result<Vec<RunTagRules>, LoopError> {
    let conversation = writer.conversation();
    let window = &episodes[conversation.sealed_episodes.len()..];
    let first = (conversation.window_start() - 1) as usize;
    let runs = conversation.episodes.iter();
    run_facts::learn(writer, parts, facts, runs, run_facts::Ask::Tags).await?;
    let mut out = Vec::with_capacity(window.len());
    for (episode, render) in conversation.episodes.iter().zip(window) {
        let fact = run_facts::of(writer, parts, facts, &episode.run_id, run_facts::Ask::Tags)
            .await?
            .ok_or_else(|| run_facts::no_start("window", &episode.run_id))?;
        let computed: Option<ComputedTagRules> = decode(fact.computed_tags)?;
        out.push(RunTagRules {
            start: render.prompt_start.saturating_sub(first),
            rules: broca_core::tags::rules_for(computed, fact.render_tags, &render.frozen_config),
            computed,
        });
    }
    Ok(out)
}

/// Whether the run froze part numbers into the model's view: a run read back from its start
/// carries the frozen choice, and a new run takes it from its plan, as its start record freezes
/// it.
/// The open run `run_id`'s own part numbering, as its start froze it.
async fn runner_of_start<W: Writer>(
    writer: &W,
    parts: &dyn Parts,
    run_id: &str,
) -> Result<Option<crate::entries::RunnerTags>, LoopError> {
    let Some(start) = writer.run_start(run_id).await? else {
        return Ok(None);
    };
    let config = run_config_of_start(&start, parts)?;
    Ok(config
        .computed_tags
        .zip(broca_core::tags::computed_rules(&config))
        .map(|(tags, rules)| crate::entries::RunnerTags {
            run_id: run_id.to_owned(),
            rules,
            checkpoint: tags.checkpoint,
        }))
}

fn frozen_render_tags(admission: &Admission) -> bool {
    admission.render_tags
        || admission
            .manifest
            .as_deref()
            .is_some_and(broca_core::tags::plan_renders_tags)
}

/// Whether `admission`'s requests show each ride as its own text block after the tool turn's
/// results, which then hold only the tools' own output: its frozen render config says
/// `ride_placement: after_results` on an Anthropic Messages route. Every other run renders each
/// ride inside its carrying result, as before.
///
/// Only runs admitted while the 12 November trial switch was on carry `after_results`; new runs
/// never get it. Keep this choice for resumed or rebuilt requests until those stored runs no
/// longer need rendering.
pub(crate) fn rides_after_results(admission: &Admission) -> bool {
    let config = &*admission.render_config;
    config.get("family_id").and_then(Value::as_str)
        == Some(broca_protocol::tags::ANTHROPIC_MESSAGES_FAMILY)
        && config
            .get(broca_provider::wire::RidePlacement::MEMBER)
            .cloned()
            .and_then(|member| {
                serde_json::from_value::<broca_provider::wire::RidePlacement>(member).ok()
            })
            == Some(broca_provider::wire::RidePlacement::AfterResults)
}

/// Read the scheduled or refused route from the records through this attempt, before any later
/// reply can change the schedule used to rebuild the request.
pub fn offline_step_route(
    operations: &broca_session_store::fold::operations::Operations,
    config: &Value,
    step: u64,
    opts: &CallOptions,
) -> Result<Option<broca_records::record::StepRoute>, LoopError> {
    crate::refusal::recorded_route(operations, config, step, opts)
}

/// The time from a run's start to its first request's own preparation (`Phase::RunPrepare`),
/// ended when it is dropped.
type RunPreparing =
    broca_session_store::metrics::ScopedTimer<Box<dyn FnOnce() -> Option<String> + Send>>;

mod compaction_setup;
mod preview;
mod run_facts;
use compaction_setup::{compaction_ctx, compaction_unavailable};
pub(crate) use preview::latest_settings;
pub use preview::{
    next_history_request, next_note_anchors, next_note_anchors_for, offline_media_request,
    offline_next_media_request, offline_request, HistoryRequestConfig,
};

/// Model steps and tool batches from the run's current state until a decision ends the run.
///
/// A step whose account spent its usage window may move the run to another account (see
/// [`crate::account_move`]): the step is then entered again on the new account's provider, under
/// the selection and render config the move made durable, until the run ends or moves again.
async fn drive<W, P, T>(
    writer: &mut W,
    parts: &dyn Parts,
    admission: &Admission,
    seams: &Seams<'_, P, T>,
    compaction: Option<&crate::compaction::Ctx>,
    previous_cut_run: Option<Box<signed_floor::Prior>>,
    mut preparing: Option<RunPreparing>,
) -> Result<Finished, LoopError>
where
    W: Writer,
    P: Provider,
    T: ToolPlane,
{
    let mut moving = None;
    let mut tool_sets = ToolSetCache::with_previous(previous_cut_run, run_facts::held(seams));
    let finished = drive_from(
        writer,
        parts,
        admission,
        seams,
        compaction,
        None,
        &mut moving,
        &mut tool_sets,
        &mut preparing,
    )
    .await?;
    let Some(mut next) = moving.take() else {
        return Ok(finished);
    };
    // The account the run left is not sent to again by this run.
    seams.provider.close_run_transport();
    // A head's turn isn't frozen in the run's start (see `Admission::head_turn`), so the
    // admission read back below says false: the run keeps the one it began under, and routing
    // hears of a head's turn at every usage wall that asks it for another account, not just
    // the first.
    let head_turn = admission.head_turn;
    loop {
        let run = run_state(writer);
        let structured_downgraded = run.structured_downgraded;
        // The run goes on under what the move refroze, as a resume reads it back.
        let mut admission = mid_run::after_refreeze(writer, parts, admission).await?;
        admission.head_turn = head_turn;
        let crate::account_move::Moving { moved, reentry } = next;
        // A strict schema the run already downgraded stays downgraded on the new provider, which
        // was built from the run's frozen config without it.
        if structured_downgraded {
            moved.provider.downgrade_structured_output();
        }
        // The new account's provider owns its transport for the rest of the run, as the run's
        // own provider does: bound to the session, seeded with what the log says the new
        // account last accepted (which a timed pause on it weighs), and completed or closed
        // with the run's end, or closed at the next move.
        let mut transport = crate::transport::Guard::bind(&moved.provider, &seams.bind);
        crate::transport::seed(
            &*writer,
            &moved.provider,
            Some(broca_records::account_identity::evidence_account(
                &moved.selection,
            )),
            &admission.render_config,
            (seams.now_ms)(),
        )
        .await?;
        let moved_seams = seams.moved_to(&moved.provider, moved.selection.clone());
        let finished = drive_from(
            writer,
            parts,
            &admission,
            &moved_seams,
            compaction,
            Some(reentry),
            &mut moving,
            &mut tool_sets,
            &mut preparing,
        )
        .await?;
        let Some(again) = moving.take() else {
            transport.finished(&finished);
            return Ok(finished);
        };
        drop(transport);
        next = again;
    }
}

/// [`drive`], from the run's current state or, with `reentry`, from inside the step a move
/// interrupted. A move at a wall puts what it made durable in `moving` and returns a placeholder
/// the caller discards.
#[allow(clippy::too_many_arguments)]
async fn drive_from<W, P, T>(
    writer: &mut W,
    parts: &dyn Parts,
    admission: &Admission,
    seams: &Seams<'_, P, T>,
    compaction: Option<&crate::compaction::Ctx>,
    reentry: Option<crate::account_move::Reentry>,
    moving: &mut Option<crate::account_move::Moving<P>>,
    tool_sets: &mut ToolSetCache,
    preparing: &mut Option<RunPreparing>,
) -> Result<Finished, LoopError>
where
    W: Writer,
    P: Provider,
    T: ToolPlane,
{
    // A return before the assistant is stored leaves its streamed display without a replacement.
    let mut live_display = display::LiveDisplay::default();
    // A compacted run's stored prompt, kept between its steps and left to the session's next run
    // (see `compaction::prompt`).
    let mut kept_prompt = compaction
        .map(|ctx| ctx.window.take_prompt())
        .unwrap_or_default();
    let result = drive_from_inner(
        writer,
        parts,
        admission,
        seams,
        compaction,
        reentry,
        moving,
        &mut live_display,
        tool_sets,
        preparing,
        &mut kept_prompt,
    )
    .await;
    if let (Some(ctx), Ok(_)) = (compaction, &result) {
        ctx.window.keep_prompt(kept_prompt.between_runs());
    }
    reset_live_display(display::Lanes::of(seams), &mut live_display).await;
    result
}

#[allow(clippy::too_many_arguments)]
async fn drive_from_inner<W, P, T>(
    writer: &mut W,
    parts: &dyn Parts,
    admission: &Admission,
    seams: &Seams<'_, P, T>,
    compaction: Option<&crate::compaction::Ctx>,
    mut reentry: Option<crate::account_move::Reentry>,
    moving: &mut Option<crate::account_move::Moving<P>>,
    live_display: &mut display::LiveDisplay,
    tool_sets: &mut ToolSetCache,
    preparing: &mut Option<RunPreparing>,
    kept_prompt: &mut crate::compaction::prompt::KeptPrompt,
) -> Result<Finished, LoopError>
where
    W: Writer,
    P: Provider,
    T: ToolPlane,
{
    let warming = Warming::of(admission, seams);
    let original_admission = admission;
    let mut changed_admission = None;
    // The pause a timed same-account wait left, which the step it resumes must match. A step
    // entered again after a move resumes no pause.
    let mut account_limit_replay = match reentry {
        Some(_) => None,
        None => account_limit_of(writer)?,
    };
    // Each window run's place in the prompt and render config, and the signed floor its runs'
    // tools set. A run adds no episode once its input is placed, so these hold until a seal
    // inside the run moves runs out of the window, which replaces them (see below). Each request
    // shares the list.
    let mut episodes = match render_history(
        writer,
        parts,
        tool_sets,
        admission.mid_run.signed_floor.as_ref(),
    )
    .await
    {
        Ok(history) => Arc::new(history),
        Err(error) => return signed_floor::finish_error(writer, seams, admission, error).await,
    };
    let window = compaction.map(|ctx| &ctx.window);
    writer.share_window(crate::compaction::WeakWindow::of(window, &episodes));
    let mut responses_removals = if crate::responses_reasoning::ResponsesReasoningRemovals::applies(
        &admission.render_config,
    ) {
        Some(
            writer
                .responses_reasoning_removals(
                    &admission.run_id,
                    writer.conversation().window_start(),
                    None,
                )
                .await?,
        )
    } else {
        None
    };
    let facts = run_facts::held(seams);
    // Each waiting ordered send, read once while it waits rather than at every boundary.
    let mut sends_read = OrderedSendsRead::for_run(admission);
    // On the current compaction contract a request numbers its parts from the entries, so the
    // runs' frozen numbering goes unused there: it's read at the run's first step only, which
    // refuses a window run whose start can't be read, as every step's read would. No run joins
    // the window during the run.
    let contract = admission.compaction_plan_version.is_some();
    let mut tag_rules_read = false;
    // What the renders rendered of each entry, which the next reuses where unchanged.
    let rendered = broca_core::compaction_v2::render::RenderCache::default();
    let mut tools = Arc::clone(&admission.tools);
    let mut manifest = plan_notes::dispatch_manifest(writer, admission)?;
    // Once per run, the run asks whether the provider's media renderer tags its own copy of each
    // request. If it does, the provider takes the run's tag choice here, and the run leaves
    // media-holding messages untagged, since preparing their media needs the parts where the
    // model put them.
    let defer_media_tags = seams
        .provider
        .defer_media_tags(frozen_render_tags(admission));
    let mut structured = structured_of(admission);
    let mut run_hooks = hook_plan(admission, seams)?;
    let stop_when = admission.stop_when.clone();
    // A crash after the run's scope was given up, before the run's end was written: the run ends
    // now, even if the scope is back. With a call still to answer, its batch does that below.
    if reentry.is_none() && unsent_calls(writer).is_none_or(|unsent| unsent.is_empty()) {
        if let Some(reason) = recorded_scope_end(writer, admission).await? {
            return finish_scope_ended(writer, seams, &admission.run_id, &reason).await;
        }
    }
    if reentry.is_none() {
        if let Some(ended) = stop_resumed(writer, seams, &admission.run_id, &stop_when).await? {
            return Ok(ended);
        }
    }
    // A crash after every call of a batch had its result but before the batch closed: it
    // closes now.
    if let Some(batch) = run_state(writer).open_batch.as_ref() {
        let ended = sealing::batch_has_all_outcomes(batch);
        if ended {
            let record = Record::BatchEnd(BatchEnd {
                run_id: admission.run_id.clone(),
                batch_id: batch.batch_id.clone(),
            });
            let mut record = Some(record);
            // The batch's close carries the budget firings its calls made due, as the barrier
            // the crash cut would have.
            writer
                .append_with(
                    &mut |conversation, operations, first_seq| {
                        let mut batch: Vec<Record> = record.take().into_iter().collect();
                        let placing = closing_places(conversation);
                        let firings = crate::budget::due(
                            conversation,
                            operations,
                            first_seq,
                            batch.len(),
                            placing,
                        );
                        batch.extend(firings);
                        batch
                    },
                    true,
                )
                .await?;
        }
    }
    // A crash after a step asked for tools and before every call was sent: the calls with no
    // durable intent never left, so they are dispatched now, in the step's batch.
    let mut step_guard = entry_guard(seams, reentry.as_ref());
    if let Some(unsent) = unsent_calls(writer).filter(|unsent| !unsent.is_empty()) {
        let step_id = run_state(writer).completed_steps;
        let started = run_state(writer).open_batch.is_some();
        let known = known_calls(writer);
        let planned = planned_calls(writer);
        // A stop asked for now and acknowledged before the crash owes the calls nothing, as a
        // live stop between the answer and the batch does: they close as not run. The durable
        // request is read here too, so a resume never sends after that acknowledgement even if
        // its cancel token was made fresh.
        let cancelled_now =
            seams.cancel.is_cancelled() || run_state(writer).cancel == Some(CancelPoint::Now);
        if cancelled_now || seams.stop.is_cancelled() {
            // A call a provider holds was sent, so it is never closed as not run. A cancel
            // takes any result already deposited and closes the rest as held calls close; a
            // stop leaves the batch parked on them, for the next process to take up.
            if known.iter().any(|known| known.held.is_some()) {
                if cancelled_now {
                    return close_held_cancelled(writer, seams, admission).await;
                }
                let ctx = held_batch_ctx(writer, seams, admission);
                return pause(
                    writer,
                    seams,
                    &admission.run_id,
                    PauseReason::ToolHeld,
                    None,
                    None,
                    ctx.as_ref(),
                )
                .await;
            }
            // A stop with none of the calls sent pauses for the restart below, which sends them
            // then.
            if cancelled_now || !known.is_empty() {
                let calls = if started { &unsent } else { &planned };
                return stopped_batch_in(
                    writer,
                    seams,
                    &admission.run_id,
                    step_id,
                    calls,
                    cancelled_now,
                    !started,
                )
                .await;
            }
        }
        if (seams.stop.is_cancelled() || seams.is_accepting_drain()) && known.is_empty() {
            return pause_before_batch(writer, seams, admission).await;
        }
        let changes = crate::compaction::Changes::of(admission, seams, episodes.signed_floor)
            .map(|changes| changes.sharing(compaction));
        match batch(
            writer,
            seams,
            admission,
            step_id,
            &step_guard,
            // The step's request isn't rendered again, so its calls cite no number.
            &[],
            &planned,
            &unsent,
            &known,
            &manifest,
            hook_runtime(run_hooks.as_ref(), admission, seams).as_ref(),
            started,
            warming.as_ref(),
            changes.as_ref(),
            admission.compaction_plan_version.is_some(),
            &mut sends_read,
        )
        .await?
        {
            BatchOutcome::Closed => {}
            BatchOutcome::Held(finished) | BatchOutcome::Stopped(finished) => return Ok(finished),
            BatchOutcome::Cancelled(closed) => {
                let finished =
                    finish(writer, seams, &admission.run_id, RunFinishReason::Cancelled).await?;
                withdraw(seams, &closed).await;
                return Ok(finished);
            }
        }
    }
    // A resumed run that enters a step a restart cut numbers the step's tries after those its
    // records hold, the cut try among them, as a live step reentry does.
    let mut step_clock = None;
    // A `client`-mode round step the serving model refused for its context window: the step is
    // entered again with the round ended, and goes once to the run's own model, uncompacted.
    let mut round_overflowed = false;
    let (mut resumed_tries, durable_media_step, spend_replay_step) = match &reentry {
        None if run_state(writer).provider_call_started => {
            let step_id = run_state(writer).completed_steps + 1;
            let records = writer.open_log_records().await?;
            // A prior StepEnd may be the last durable boundary. Only an existing start for
            // the next step makes it a replay; starts written below are live steps.
            let started = records.iter().any(|(_, record)| matches!(record,
                Record::StepStart(start) if start.run_id == admission.run_id && start.step_id == step_id
            ));
            // Only the newest pause counts. A step that a spending limit held, and that a restart
            // or another pause interrupted since then, starts over like any interrupted step: at
            // an ordinary boundary, which places the messages that wait.
            let held_by_spending =
                started && run_state(writer).paused == Some(PauseReason::SpendLimit);
            let account = run_selection(seams, admission).and_then(|s| s.account_ref.clone());
            step_clock = client_fallback::recorded_clock(&records, admission, step_id, account);
            (
                Some((
                    step_id,
                    attempt::next_attempt(&records, &admission.run_id, step_id),
                )),
                started.then_some(step_id),
                held_by_spending.then_some(step_id),
            )
        }
        _ => (None, None, None),
    };
    loop {
        let admission = changed_admission.as_ref().unwrap_or(original_admission);
        // A live reentry writes no start. A timed account-limit replay writes a start to end
        // the pause but takes no new input: its request must match the one the provider refused.
        let mut entering = reentry.take();
        let replaying_account_limit = account_limit_replay.is_some();
        let replaying_spend_limit =
            spend_replay_step == Some(run_state(writer).completed_steps + 1);
        let replaying_boundary = replaying_account_limit || replaying_spend_limit;
        let mut media_step = entering.as_mut().map_or_else(Default::default, |entering| {
            std::mem::take(&mut entering.media)
        });
        // Rederive any budget firings a crash left unwritten after a durable tool turn, before
        // the next new step.
        if entering.is_none() && !replaying_boundary {
            writer
                .append_with(
                    &mut |conversation, operations, first_seq| {
                        crate::budget::due(conversation, operations, first_seq, 0, 0)
                    },
                    true,
                )
                .await?;
        }
        let completed_steps = run_state(writer).completed_steps;
        // Step ids count from 1 within a run.
        let step_id = completed_steps + 1;
        debug_assert!(entering
            .as_ref()
            .is_none_or(|entering| entering.step_id == step_id));
        if entering.is_none() && !replaying_boundary {
            if let Some(error) = call_ready::step_refused(writer, seams).await {
                let (run_id, reason) = (&admission.run_id, RunFinishReason::Error);
                return end_with_error(writer, seams, run_id, reason, &error).await;
            }
        }
        // A new step or a cancel places waiting messages with its start or end record. Check
        // for cancellation as the batch is built, before a shutdown pause, which leaves steers
        // for the resume regardless of the run's restart policy.
        let run_id = admission.run_id.clone();
        let cancelled_now = seams.cancel.is_cancelled();
        let stopping = seams.stop.is_cancelled();
        let now = (seams.now_ms)();
        let mut cancelled_end = Some(run_end(writer, &run_id, RunFinishReason::Cancelled, now));
        let mut restart_pause = Some(restart_pause(&run_id, now));
        // Apply any view the compaction provider handed over before the next new step starts.
        // A boundary that ends the run applies none; a timed replay keeps the refused view.
        let ending = cancelled_now
            || stopping
            || seams.is_accepting_drain()
            || writer
                .operations()
                .run
                .as_ref()
                .is_some_and(|run| run.cancel.is_some());
        if let (Some(ctx), false) = (compaction, ending || replaying_boundary) {
            // A cut an earlier step applied is sealed before this one starts (see `waiting_cut`).
            let after_input = crate::repetition::after_input(&admission.render_config);
            if waiting_cut::seal(writer, seams, ctx, after_input).await {
                // The seal moved the runs wholly before the cut out of the window and kept only
                // those whose settings still shape a request (see `Conversation::seal_window`).
                // The run's list is read again from the sealed conversation, as a run starting now
                // would read it, so later steps carry the bounded list rather than every run the
                // history held when this run started. Every renderer gives the same bytes for both
                // lists (`openai_responses_chatgpt::reduce_episodes`).
                episodes = match render_history(
                    writer,
                    parts,
                    tool_sets,
                    admission.mid_run.signed_floor.as_ref(),
                )
                .await
                {
                    Ok(history) => Arc::new(history),
                    Err(error) => {
                        return signed_floor::finish_error(writer, seams, admission, error).await
                    }
                };
            }
            if let Err(message) = crate::compaction::apply_boundary(
                writer,
                admission,
                seams,
                ctx,
                step_id,
                episodes.signed_floor,
            )
            .await?
            {
                return compaction_unavailable(writer, seams, admission, &message).await;
            }
        }
        if !ending {
            signed_floor::follow_view(writer, admission, compaction, tool_sets, &mut episodes)
                .await?;
        }
        // Queued sends with a delivery order are read before the batch is built, since their
        // records may be sealed. One queued after this read waits for the next boundary.
        client_fallback::start_clock(&mut step_clock, seams, admission, entering.is_none());
        let ordered = if entering.is_none() && !replaying_boundary {
            Box::pin(ordered_sends(writer, &mut sends_read)).await?
        } else {
            Default::default()
        };
        // A view first rendered by a same-step retry waits for the next eligible boundary:
        // every attempt of an already sent step keeps its plan.
        let next_boundary = entering.is_none() && !replaying_boundary && !ending;
        let replaying_apply = next_boundary
            && durable_media_step == Some(step_id)
            && admission.mid_run.replay.applied_at(step_id);
        let test_mid_run = next_boundary
            && !replaying_apply
            && tests_mid_run_refresh(writer.operations(), step_id);
        // A live reentry still checks for a cancel or stop that came while routing ran.
        let mut deferred_reply_start = false;
        let boundary = if entering.is_some() && !ending && !seams.is_accepting_drain() {
            Vec::new()
        } else {
            writer
                .append_with(
                    &mut |conversation, operations, first_seq| {
                        let run = operations.run.as_ref().expect("a run is active");
                        let stopping = stopping || seams.is_accepting_drain();
                        if !(cancelled_now || run.cancel.is_some()) && stopping {
                            return restart_pause.take().into_iter().collect();
                        }
                        if cancelled_now || run.cancel.is_some() {
                            let mut batch = placed_copies(operations, &run_id);
                            batch.extend(cancelled_end.take());
                            return batch;
                        }
                        let (started_at_ms, account_ref) = client_fallback::started(&step_clock);
                        deferred_reply_start = defers_reply_start(operations, step_id);
                        let start = Record::StepStart(StepStart {
                            run_id: run_id.clone(),
                            step_id,
                            // The message id is assigned once the batch's record seqs are known.
                            mid: None,
                            started_at_ms,
                            account_ref,
                            steers: Vec::new(),
                        });
                        if run.next_start_keeps_waiting() {
                            // This start leaves the accepted messages waiting for the next step,
                            // so a copy placed here would be placed there again. That is true of
                            // more starts than `replaying_boundary` names: routing can refuse a
                            // restarted run at a spending limit between two steps, and the next
                            // step then never started.
                            return vec![start];
                        }
                        // A step starts: ordered sends whose first possible mode here is `steer` or
                        // `turn_system` are delivered, and expired ones end, in queue order,
                        // according to `broca_core::delivery_order`. Their records come first, then
                        // every waiting message's copy (steers before deliveries), then the step's
                        // start, which also takes the step's held-release steer baseline.
                        let mut batch = Vec::new();
                        let mut delivered = Vec::new();
                        let queued = sends_at_boundary(operations, &ordered, &run_id);
                        // A turn-scoped system message is possible only where the route takes one:
                        // after the message it would follow (the last one placed here so far, else
                        // the last steered, else the conversation's last) and, on a route that
                        // needs it last, with no user message to follow it in this request. Any
                        // later send that may steer counts as a user message following it.
                        let mut preceding = run
                            .pending_steers
                            .iter()
                            .rev()
                            .find_map(|pending| pending.messages.last())
                            .or(conversation.newest().map(|message| &**message))
                            .map(std::borrow::Cow::Borrowed);
                        let last_user = queued.iter().rposition(|(_, send)| {
                            send.tier_matches
                                && !send.order.expired_at(now)
                                && send.order.modes.contains(&DeliveryMode::Steer)
                        });
                        for (index, (pending, send)) in queued.iter().enumerate() {
                            if send.order.expired_at(now) {
                                batch.push(Record::SendEnded(SendEnded {
                                    submission_id: pending.submission_id.clone(),
                                    reason: Some(json!({"kind": "expired"})),
                                }));
                                continue;
                            }
                            if !send.tier_matches {
                                continue;
                            }
                            let has_text = appended_text(&send.input).is_some();
                            let followed_by_user = last_user.is_some_and(|last| last > index);
                            let boundary = Boundary {
                                turn_system: seams
                                    .provider
                                    .turn_system_possible(preceding.as_deref(), followed_by_user),
                                ..Boundary::STEP
                            };
                            let (mode, placement, input) =
                                match choose_mode(&send.order, boundary, has_text) {
                                    Some(DeliveryMode::Steer) => {
                                        ("steer", Placement::Delivered, send.input.clone())
                                    }
                                    Some(DeliveryMode::TurnSystem) => (
                                        "turn_system",
                                        Placement::DeliveredTurnSystem,
                                        turn_system_input(send, &pending.submission_id),
                                    ),
                                    _ => continue,
                                };
                            let seq = first_seq + batch.len() as u64;
                            delivered.extend(input.iter().map(|message| {
                                Record::Input(Input {
                                    // A delivered copy's media are stored where the send's queued
                                    // record stored them.
                                    media: send.media_of(message),
                                    run_id: run_id.clone(),
                                    placement,
                                    message: Arc::new(message.clone()),
                                    written_at_ms: send.written_at_ms,
                                    submission_id: Some(pending.submission_id.clone()),
                                    notice: None,
                                    tags_v1: None,
                                    receipt_seq: Some(seq),
                                    pruned: Vec::new(),
                                })
                            }));
                            if let Some(last) = input.last() {
                                preceding = Some(std::borrow::Cow::Owned(last.clone()));
                            }
                            batch.push(Record::Delivery(Delivery {
                                submission_id: pending.submission_id.clone(),
                                run_id: run_id.clone(),
                                mode: mode.into(),
                                input,
                                tool_call_id: None,
                                appended_text: None,
                                written_at_ms: send.written_at_ms,
                                tags_v1: None,
                                input_listed: Some(true),
                                message: None,
                            }));
                        }
                        batch.extend(placed_copies(operations, &run_id));
                        batch.extend(delivered);
                        step_guard = tool_open_guard(seams).at_step_start();
                        batch.push(start);
                        batch
                    },
                    replaying_apply,
                )
                .await?
        };
        match decision(&boundary) {
            Some(Record::RunEnd(end)) => return Ok(finished(writer, end.reason)),
            Some(Record::Pause(_)) => {
                let mut paused = finished(writer, RunFinishReason::Interrupted);
                paused.paused = Some(PauseReason::Restart);
                return Ok(paused);
            }
            _ => {}
        }
        // A persistent run's renewal or time reminder, recorded after the messages the step's
        // start placed and before the request that carries it.
        if next_boundary {
            let due = persistent::boundary_due(writer, admission, step_id, now).await?;
            persistent::record_due(writer, &due, &run_id).await?;
        }
        drop(preparing.take());
        let mut request_timing = broca_session_store::metrics::Phase::RequestPrepare
            .start()
            .with_session(|| Some(broca_core::session_addr(&seams.bind)));
        let run_rules = if contract && tag_rules_read {
            Vec::new()
        } else {
            tag_rules_read = true;
            run_tag_rules(writer, parts, &episodes, &facts).await?
        };
        let enrollment = writer.enrollment().await?;
        if compaction.is_some() {
            kept_prompt
                .update(
                    writer,
                    &episodes,
                    enrollment.as_ref(),
                    crate::repetition::after_input(&admission.render_config),
                )
                .await?;
        }
        let mut opts = call_options(
            writer,
            admission,
            &tools,
            &episodes,
            &run_rules,
            seams.session_address.clone(),
            step_id,
            compaction.is_some(),
            defer_media_tags,
            enrollment.as_ref(),
            compaction.map(|_| &mut *kept_prompt),
            None,
        )?;
        if let Some(removals) = &mut responses_removals {
            removals.apply(&mut opts, step_id);
        }
        // The step names the account routing gives the run now.
        if let Some(context) = opts.step_context.as_mut() {
            let selection = run_selection(seams, admission);
            context.credential_id = selection.map(|selection| selection.credential_id.clone());
            context.account_ref = selection.and_then(|selection| selection.account_ref.clone());
        }
        let finalizing = crate::budget::finalize_tool_choice(writer.operations(), &mut opts);
        // The session's original system message, which a plan's system text takes the place of
        // in the provider view below.
        let durable_system: Vec<Message> = opts.prompt.first().cloned().into_iter().collect();
        // What the step's request waits for before it can be rendered (`Seams::model_call_ready`,
        // such as the session's media) is waited for here, before anything below renders it: the
        // compaction estimate, the enrolling run's own estimate, the output cap's estimate and the
        // check of a request an account-limit pause refused. When the wait fails, none of those
        // renders: the model call's own wait then fails the step with that error before anything
        // is sent, so the run still ends with its end record.
        request_timing.pause();
        let media_timing = broca_session_store::metrics::Phase::MediaWait
            .start()
            .with_session(|| Some(broca_core::session_addr(&seams.bind)));
        let readiness = match &seams.model_call_ready {
            Some(ready) => tokio::select! {
                ready = ready.ready() => ready,
                _ = seams.cancel.cancelled() => {
                    return finish(writer, seams, &admission.run_id, RunFinishReason::Cancelled)
                        .await;
                }
            },
            None => Ok(()),
        };
        let call_ready = readiness.is_ok();
        drop(media_timing);
        request_timing.resume();
        // A refresh accepted just before StepStart is eligible, even if the run only saw it
        // while appending the boundary. The actor checks acceptance against the original start.
        let test_mid_run = test_mid_run
            || (next_boundary
                && !replaying_apply
                && mid_run::waits_for_view(writer.operations())
                && tests_mid_run_refresh(writer.operations(), step_id));
        let mut live_before_apply = test_mid_run.then(|| opts.clone());
        // The part numbers the step's request shows, recorded on each of its attempts so a
        // citation of a number in its answer can be resolved later (`tag_read`). Only a request
        // rendered for the compaction contract shows numbers.
        let mut shown_tags = Vec::new();
        if let Some(ctx) = compaction.filter(|_| call_ready) {
            let cut = durable_media_step.filter(|_| entering.is_none() && !replaying_account_limit);
            let after_apply = mid_run::recovery_ride(writer, admission, cut).await?;
            let prepared = crate::compaction::prepare(
                writer,
                parts,
                admission,
                seams,
                ctx,
                step_id,
                opts,
                &episodes,
                &mut *kept_prompt,
                &rendered,
                entering.as_ref().map(|entering| &*entering.accepted_under),
                entering
                    .as_ref()
                    .and_then(|entering| entering.overflow.as_deref()),
                &mut media_step,
                (durable_media_step == Some(step_id) && after_apply != AfterApply::Unsent)
                    || account_limit_replay.is_some(),
                after_apply,
            )
            .await?;
            let overflow = matches!(prepared, crate::compaction::Send::OverflowRideUnanswered)
                .then(|| entering.take())
                .flatten();
            match compaction_setup::finish_preparation(
                writer, seams, admission, step_id, prepared, overflow,
            )
            .await?
            {
                std::ops::ControlFlow::Continue(ready) => opts = *ready,
                std::ops::ControlFlow::Break(closed) => return Ok(closed),
            }
            // A ride can bring a view of its own.
            signed_floor::follow_view(writer, admission, compaction, tool_sets, &mut episodes)
                .await?;
            if let Some(removals) = &mut responses_removals {
                removals
                    .cover(writer, &admission.run_id, &mut opts, step_id)
                    .await?;
            }
            shown_tags = broca_session_store::record::TagRange::of_sorted(&rendered.shown_tags());
        }
        let opts = with_plan_system(writer, admission, &durable_system, opts);
        let mut fallback_opts = plan_notes::for_fallback(writer, admission, seams.provider, &opts)?;
        let opts = if call_ready {
            persistent::project(
                writer,
                admission,
                plan_notes::project(writer, admission, opts)?,
            )
        } else {
            opts
        };
        let overflowed = std::mem::take(&mut round_overflowed);
        let fallback_allowed = plan_notes::fallback_allowed(
            writer,
            admission,
            &opts,
            fallback_opts.as_ref(),
            overflowed,
        );
        let blocked = fallback_send::blocked(seams, admission).await;
        let mut route = mid_run::first_route(
            writer,
            parts,
            &seams.bind,
            seams.provider,
            mid_run::FirstRoute {
                blocked: &blocked,
                cut_step: durable_media_step
                    .filter(|_| (next_boundary || replaying_spend_limit) && call_ready),
                step: step_id,
                applied_eligibility: fallback_allowed,
                prompt: &opts.prompt,
                admission,
            },
            || {
                step_clock
                    .take()
                    .unwrap_or_else(|| client_fallback::clock(seams, admission))
            },
        )
        .await?;
        let mut opts = client_fallback::routed_options(
            writer,
            seams,
            &mut route,
            step_id,
            opts,
            &mut fallback_opts,
            (&mut media_step, compaction),
        );
        if test_mid_run && call_ready {
            if let Some(next) = Box::pin(mid_run::apply(
                writer,
                parts,
                seams.provider,
                admission,
                step_id,
                &opts,
            ))
            .await?
            {
                tools = Arc::clone(&next.tools);
                manifest = plan_notes::dispatch_manifest(writer, &next)?;
                episodes = Arc::new(
                    render_history(writer, parts, tool_sets, next.mid_run.signed_floor.as_ref())
                        .await?,
                );
                let rebuilt = Box::pin(mid_run::rebuild_after_apply(
                    writer,
                    parts,
                    &next,
                    live_before_apply
                        .take()
                        .expect("a step testing a refresh keeps its live input"),
                    &episodes,
                    seams,
                    compaction,
                    step_id,
                    &mut *kept_prompt,
                    &rendered,
                    &mut media_step,
                ))
                .await?;
                let mut rebuilt = match rebuilt {
                    std::ops::ControlFlow::Continue(ready) => *ready,
                    std::ops::ControlFlow::Break(closed) => return Ok(closed),
                };
                signed_floor::follow_view(writer, &next, compaction, tool_sets, &mut episodes)
                    .await?;
                if let Some(removals) = &mut responses_removals {
                    removals
                        .cover(writer, &admission.run_id, &mut rebuilt, step_id)
                        .await?;
                }
                let rebuilt = with_plan_system(writer, &next, &durable_system, rebuilt);
                opts = mid_run::prepare_applied_step(
                    writer,
                    seams,
                    &next,
                    &opts,
                    rebuilt,
                    mid_run::AppliedStepRoute {
                        route: &mut route,
                        step: step_id,
                        blocked: &blocked,
                        overflowed,
                        fallback: &mut fallback_opts,
                        shown_tags: &mut shown_tags,
                        rendered: &rendered,
                        media: &mut media_step,
                        compaction,
                    },
                )?;
                run_hooks = hook_plan(&next, seams)?;
                changed_admission = Some(next);
                deferred_reply_start = false;
            }
        }
        let admission = changed_admission.as_ref().unwrap_or(original_admission);
        // A step resumed after a timed account pause is sent again only if it renders the request
        // the provider refused byte for byte; otherwise, the run ends interrupted rather than
        // sending a request the pause wasn't for.
        if let Some(pause) = account_limit_replay.take().filter(|_| call_ready) {
            use sha2::Digest as _;
            let bytes = seams
                .provider
                .try_render_request(&opts)
                .map_err(|error| LoopError::Parts(error.message))?;
            if pause.failed_step != StepId(step_id)
                || pause.request_body_len != bytes.len() as u64
                || pause.request_body_sha256 != format!("{:x}", sha2::Sha256::digest(&bytes))
            {
                let error = broca_core::account_limit_pause::request_changed_error();
                return end_with_error(
                    writer,
                    seams,
                    &admission.run_id,
                    RunFinishReason::Interrupted,
                    &error,
                )
                .await;
            }
        }
        // A strict structured-output schema the provider refuses as too large a grammar is
        // downgraded once: the downgrade is durable, the provider renders without the strict
        // flag, and the same step is sent again, with the refused attempt counting toward its
        // retries.
        let mut downgraded_now = false;
        // A step entered again counts the retries its refused attempts used, and
        // records its attempts after theirs. A step that the loop below sends again moves this
        // ordinal on, too.
        let entered_retries = entering.as_ref().map_or(0, |entering| entering.retries);
        let mut first_attempt = match &entering {
            Some(entering) => entering.first_attempt,
            None => resumed_tries
                .take()
                .filter(|(resumed, _)| *resumed == step_id)
                .map_or(0, |(_, next)| next),
        };
        let mut prior_retries = entered_retries;
        // The retries of an attempt the run's own model refused, which the re-sent step's count.
        let mut refusal_retries = 0u32;
        drop(request_timing);
        // A seal or a plan applied before this request can have replaced the list.
        writer.share_window(crate::compaction::WeakWindow::of(window, &episodes));
        let mut check_spend = call_ready;
        let mut probe_for_reasoning = route
            .client
            .as_ref()
            .is_some_and(|client| client.probe_for_reasoning);
        let outcome = loop {
            if std::mem::take(&mut check_spend) {
                match Box::pin(spend_limit::check(
                    writer, seams, admission, step_id, &route, &opts,
                ))
                .await
                {
                    Ok(Some(pause)) => {
                        return pause::write_pause(writer, seams, *pause, None).await
                    }
                    Ok(None) => {}
                    Err(spend_limit::CheckError::Read(error)) => return Err(error),
                    Err(spend_limit::CheckError::Request(error)) => {
                        break Err(StepFailure::Error(error, 0, None))
                    }
                }
            }
            if let Some(error) = signed_floor::ready(&readiness, seams.provider, admission, &opts) {
                break Err(StepFailure::Error(Box::new(error), 0, None));
            }
            if std::mem::take(&mut deferred_reply_start) {
                mid_run::announce_request_ready(writer, &admission.run_id, step_id).await?;
            }
            if std::mem::take(&mut probe_for_reasoning) {
                tracing::info!(
                    session_addr = %broca_core::session_addr(&seams.bind),
                    run_id = %admission.run_id,
                    "probing the run's model because the latest assistant message contains its signed reasoning"
                );
            }
            let outcome = model_step(
                writer,
                Some(parts),
                seams,
                &admission.run_id,
                step_id,
                Arc::clone(&opts),
                requested_cache_ttl(admission),
                admission.account_limit_pause,
                first_attempt,
                run_selection(seams, admission),
                live_display,
                responses_removals.as_mut(),
                tool_sets.through(),
                None,
                route.routing(),
                admission,
            )
            .await?;
            // A failed call may be retried on a downgraded grammar or another account.
            if outcome.is_err() {
                reset_live_display(display::Lanes::of(seams), live_display).await;
            }
            if let Err(StepFailure::Error(error, retries_used, _)) = &outcome {
                // The provider decides: it answers yes only for its own strict schema's refusal.
                if !downgraded_now && seams.provider.structured_output_grammar_rejection(error) {
                    writer
                        .append(
                            &[Record::StructuredDowngraded(
                                broca_session_store::record::StructuredDowngraded {
                                    run_id: admission.run_id.clone(),
                                },
                            )],
                            true,
                        )
                        .await?;
                    seams.provider.downgrade_structured_output();
                    if let Some(frozen) = structured.as_mut() {
                        frozen.downgrade_grammar();
                    }
                    downgraded_now = true;
                    prior_retries = entered_retries.saturating_add(*retries_used);
                    let records = writer.open_log_records().await?;
                    first_attempt = attempt::next_attempt(&records, &admission.run_id, step_id)
                        .max(first_attempt);
                    continue;
                }
            }
            // A `client`-mode episode retries or defers its own model's refusal itself.
            let outcome = match outcome {
                Ok(step) if route.client.is_some() => {
                    client_fallback::after_refusal(writer, seams, admission, step_id, &opts)
                        .refused(
                            step,
                            &mut route,
                            first_attempt,
                            live_display,
                            tool_sets.through(),
                        )
                        .await?
                }
                outcome => outcome,
            };
            // The run's own model refused the step: the refusal's billed usage and the schedule
            // it arms are durable before the same step is re-sent to the fallback model. The
            // refused answer is not kept. A resume after that barrier sends the step there.
            if let Ok(step) = &outcome {
                let refused = step.finish_reason == FinishReason::ContentFilter;
                let target = route.resend_to(&step.message, refused).cloned();
                if let Some(fallback) = fallback_send::allowed_resend(
                    target,
                    writer,
                    seams,
                    admission,
                    (step_id, step),
                    &opts,
                )
                .await
                {
                    let now = Some((seams.now_ms)()).filter(|at| *at != 0);
                    let schedule = broca_core::refusal_fallback::on_source_refusal(
                        crate::refusal::schedule(writer)?.as_ref(),
                        &admission.model,
                        &fallback,
                        now,
                    );
                    let refused = refused::record(admission, step_id, step, &schedule, now)?;
                    writer.append(&[refused], true).await?;
                    let mut again = reserve_for(
                        writer,
                        step_id,
                        fallback_opts
                            .take()
                            .unwrap_or_else(|| Arc::unwrap_or_clone(opts)),
                        Some(fallback),
                    );
                    media_step.use_fallback(true);
                    again.media_fit = media_step.fit(again.media_fit.managed());
                    opts = Arc::new(again);
                    // The refused attempt's deltas already reached display subscribers.
                    reset_live_display(display::Lanes::of(seams), live_display).await;
                    refusal_retries = step.retries_used;
                    let records = writer.open_log_records().await?;
                    first_attempt = attempt::next_attempt(&records, &admission.run_id, step_id)
                        .max(first_attempt);
                    route.reroute(seams.provider);
                    continue;
                }
            }
            break match outcome {
                Ok(mut step) => {
                    step.retries_used = step
                        .retries_used
                        .saturating_add(prior_retries)
                        .saturating_add(refusal_retries);
                    Ok(step)
                }
                Err(StepFailure::Error(error, retries, limited)) => Err(StepFailure::Error(
                    error,
                    retries
                        .saturating_add(prior_retries)
                        .saturating_add(refusal_retries),
                    limited,
                )),
                Err(failure) => Err(failure),
            };
        };
        let step = match outcome {
            Ok(step) => step,
            Err(StepFailure::Cancelled) => {
                return finish(writer, seams, &admission.run_id, RunFinishReason::Cancelled).await;
            }
            Err(StepFailure::Restarted) => {
                return stops::pause_before_batch(writer, seams, admission).await;
            }
            Err(StepFailure::NotSent) => unreachable!("only a fallback retry goes unsent"),
            Err(StepFailure::Error(error, retries, limited)) => {
                // The error names the run's account or credential where it is scoped to one.
                let selection = run_selection(seams, admission);
                let mut error = Box::new(broca_core::provider_errors::stamp_credential(
                    *error,
                    selection.and_then(|selection| selection.account_ref.as_deref()),
                    selection.map(|selection| selection.credential_id.as_str()),
                ));
                use broca_protocol::error::MediaFailure;
                let mut terminal_media = None;
                let mut terminal_provider =
                    route.model(&admission.model).provider_module_id.clone();
                if let Some(failure) = error
                    .media_failure
                    .take()
                    .filter(|_| opts.media_fit.managed())
                {
                    let fallback = route.fallback_target().is_some();
                    let retry = match *failure {
                        MediaFailure::BeforeSend(over) => {
                            if matches!(opts.media_fit, broca_protocol::media_limits::Fit::Check) {
                                media_step.exceeded(&seams.bind.session, over, fallback);
                                true
                            } else {
                                false
                            }
                        }
                        MediaFailure::Refused(refusal) if !media_step.already_retried() => {
                            media_step.refused(
                                crate::compaction::media::OriginalRefusal {
                                    detail: refusal,
                                    error: error.clone(),
                                    provider: terminal_provider.clone(),
                                },
                                fallback,
                            );
                            true
                        }
                        MediaFailure::Refused(refusal) => {
                            terminal_media = Some(refusal);
                            false
                        }
                        MediaFailure::RetryBlocked => {
                            if let Some(original) = media_step.take_refusal() {
                                error = original.error;
                                terminal_media = Some(original.detail);
                                terminal_provider = original.provider;
                            }
                            false
                        }
                    };
                    if retry {
                        let first_attempt = attempt::next_attempt(
                            &writer.open_log_records().await?,
                            &admission.run_id,
                            step_id,
                        );
                        let (refused, accepted_under) = match entering {
                            Some(entering) => (entering.refused, entering.accepted_under),
                            None => (Vec::new(), Box::new(admission.clone())),
                        };
                        reentry = Some(crate::account_move::Reentry {
                            step_id,
                            refused,
                            retries,
                            first_attempt,
                            accepted_under,
                            overflow: None,
                            media: media_step,
                            release_baseline: step_guard.release_baseline(),
                        });
                        continue;
                    }
                }
                if terminal_media.is_some() {
                    error.class = broca_protocol::ErrorClass::Permanent;
                }
                // Only the provider establishes a token-window refusal, which asks for a
                // smaller view: the step is entered again, rides `over_limit` with the
                // provider's own count. Silence ends the run with the original error; otherwise
                // the step is sent once more. A second refusal ends at the context ceiling with the
                // provider's numbers. Without a compaction provider the refusal ends the run as
                // any error does.
                let round_step = route.client.is_some() && route.fallback_target().is_some();
                if error.class == broca_protocol::ErrorClass::ContextOverflow
                    && (compaction.is_some() || round_step)
                {
                    use broca_core::compaction::view::{
                        reported_limit_tokens, reported_prompt_tokens,
                    };
                    if round_step
                        || entering
                            .as_ref()
                            .is_none_or(|entering| entering.overflow.is_none())
                    {
                        let first_attempt = attempt::next_attempt(
                            &writer.open_log_records().await?,
                            &admission.run_id,
                            step_id,
                        );
                        let (refused, accepted_under) = match entering {
                            Some(entering) => (entering.refused, entering.accepted_under),
                            None => (Vec::new(), Box::new(admission.clone())),
                        };
                        reentry = Some(crate::account_move::Reentry {
                            step_id,
                            refused,
                            retries,
                            first_attempt,
                            accepted_under,
                            overflow: (!round_step).then_some(error),
                            media: media_step,
                            release_baseline: step_guard.release_baseline(),
                        });
                        round_overflowed = round_step;
                        continue;
                    }
                    let request_tokens = reported_prompt_tokens(&error.message);
                    let window = reported_limit_tokens(&error.message).or(admission.context_limit);
                    let detail = window
                        .zip(request_tokens)
                        .map(|(window, size)| {
                            serde_json::to_value(broca_protocol::ContextCeilingDetail::new(
                                window,
                                size,
                                "over_window",
                            ))
                        })
                        .transpose()
                        .map_err(|e| LoopError::Parts(e.to_string()))?;
                    writer
                        .append(
                            &[Record::CeilingDecided(CeilingDecided { step_id, detail })],
                            false,
                        )
                        .await?;
                    return finish(
                        writer,
                        seams,
                        &admission.run_id,
                        RunFinishReason::ContextCeiling,
                    )
                    .await;
                }
                // A definite sign-in failure can move the same step to another routed account.
                // All other auth errors retain their existing resumable pause.
                if error.class == broca_protocol::ErrorClass::Auth {
                    if crate::account_move::signed_out_selection(seams, admission, &error, step_id)
                        .is_none()
                    {
                        return pause(
                            writer,
                            seams,
                            &admission.run_id,
                            PauseReason::AuthRequired,
                            Some(*error),
                            None,
                            None,
                        )
                        .await;
                    }
                    let records = writer.open_log_records().await?;
                    let mut refused = entering
                        .as_ref()
                        .map(|entry| entry.refused.clone())
                        .unwrap_or_else(|| {
                            crate::account_move::refused_in_step(
                                &records,
                                &admission.run_id,
                                step_id,
                            )
                        });
                    let mut error = *error;
                    let outcome = crate::account_move::signed_out(
                        writer,
                        parts,
                        seams,
                        admission,
                        step_id,
                        &error,
                        &mut refused,
                    )
                    .await?;
                    let sign_in = match outcome {
                        Some(crate::account_move::AtWall::Moved(moved)) => {
                            crate::account_move::record_move(writer, seams, admission, &moved)
                                .await?;
                            let first_attempt =
                                attempt::next_attempt(&records, &admission.run_id, step_id);
                            *moving = Some(crate::account_move::Moving {
                                moved,
                                reentry: crate::account_move::Reentry {
                                    step_id,
                                    refused,
                                    retries,
                                    first_attempt,
                                    accepted_under: entering
                                        .map(|entry| entry.accepted_under)
                                        .unwrap_or_else(|| Box::new(admission.clone())),
                                    overflow: None,
                                    media: media_step,
                                    release_baseline: step_guard.release_baseline(),
                                },
                            });
                            return Ok(finished(writer, RunFinishReason::Interrupted));
                        }
                        Some(crate::account_move::AtWall::Ended(end)) => {
                            return close_out::finish_step_error(
                                writer,
                                &admission.run_id,
                                (seams.now_ms)(),
                                &end,
                                None,
                                &terminal_provider,
                                retries,
                            )
                            .await;
                        }
                        Some(crate::account_move::AtWall::Stopped)
                            if seams.cancel.is_cancelled() =>
                        {
                            return finish(
                                writer,
                                seams,
                                &admission.run_id,
                                RunFinishReason::Cancelled,
                            )
                            .await;
                        }
                        at_wall => {
                            let now = (seams.now_ms)();
                            crate::account_move::sign_in_outcome(at_wall, &mut error, now)
                        }
                    };
                    let mut finished = pause(
                        writer,
                        seams,
                        &admission.run_id,
                        PauseReason::AuthRequired,
                        Some(error),
                        None,
                        None,
                    )
                    .await?;
                    finished.sign_in = sign_in;
                    return Ok(finished);
                }
                // The provider refused the account's limit, which resets soon enough that the
                // session's cache on that account outlives the wait: the run pauses on the same
                // account until then.
                if let Some(pause_on) = account_limit_pause(
                    writer,
                    seams,
                    admission,
                    step_id,
                    limited.as_deref(),
                    &error,
                )
                .await?
                {
                    // After a routing wait, a repeat wall on that account asks routing again
                    // even if the provider's own reset is now close enough to wait for.
                    if seams.account_continue.is_none()
                        || !waited_for_routing(
                            writer,
                            &admission.run_id,
                            step_id,
                            Some(&pause_on.credential_id),
                        )
                        .await?
                    {
                        return pause(
                            writer,
                            seams,
                            &admission.run_id,
                            PauseReason::AccountLimit,
                            Some(*error),
                            Some(pause_on),
                            None,
                        )
                        .await;
                    }
                }
                // Without a same-account wait, routing may move the run at a quota wall or tell
                // it when capacity will be back. Its answer stays on the pause or terminal error.
                if let Some(limited) = limited.as_deref() {
                    // The step's earlier refusals: carried across a move in this process, else
                    // read from the run's records, since a run paused or crashed at a wall
                    // resumes the step with nothing in memory.
                    let mut refused = match entering.as_ref() {
                        Some(entering) => entering.refused.clone(),
                        None => {
                            let mut records = writer.open_log_records().await?;
                            records.retain(|(seq, _)| *seq < limited.seq);
                            crate::account_move::refused_in_step(
                                &records,
                                &admission.run_id,
                                step_id,
                            )
                        }
                    };
                    match crate::account_move::at_wall(
                        writer,
                        parts,
                        seams,
                        admission,
                        step_id,
                        limited,
                        error.retry_after_secs,
                        &mut refused,
                    )
                    .await?
                    {
                        Some(crate::account_move::AtWall::Moved(moved)) => {
                            let accepted_under = match entering {
                                Some(entering) => entering.accepted_under,
                                None => Box::new(admission.clone()),
                            };
                            *moving = Some(crate::account_move::Moving {
                                moved,
                                reentry: crate::account_move::Reentry {
                                    step_id,
                                    refused,
                                    retries,
                                    first_attempt: limited.attempt.attempt.saturating_add(1),
                                    accepted_under,
                                    overflow: None,
                                    media: media_step,
                                    release_baseline: step_guard.release_baseline(),
                                },
                            });
                            return Ok(finished(writer, RunFinishReason::Interrupted));
                        }
                        Some(crate::account_move::AtWall::Held(ref answer))
                            if answer.spend_limit.is_some()
                                && seams
                                    .account_continue
                                    .is_some_and(|accounts| accounts.spend_budget().is_some()) =>
                        {
                            if let Some(wall) =
                                limited.attempt.account_observation.limit.as_ref().and_then(
                                    |limit| {
                                        crate::account_move::QuotaWall::new(
                                            limited,
                                            limit,
                                            error.retry_after_secs,
                                        )
                                    },
                                )
                            {
                                let detail =
                                    answer.spend_limit.clone().expect("checked hold detail");
                                let record = Box::new(broca_session_store::record::SpendLimitPause {
                                    detail: *detail,
                                    request_id: admission.run_id.clone(),
                                    question: broca_session_store::record::SpendLimitQuestion::RoutingContinuation { wall_attempt_seq: wall.attempt_seq },
                                });
                                crate::account_move::with_routing_answer(
                                    &mut error,
                                    answer.clone(),
                                    (seams.now_ms)(),
                                );
                                let mut error = serde_json::to_value(&*error)
                                    .map_err(|error| LoopError::Parts(error.to_string()))?;
                                error["continuation_wall"] =
                                    spend_limit::continuation_wall(wall, seams, step_id)?;
                                return spend_limit::park(
                                    writer,
                                    seams,
                                    admission,
                                    record,
                                    Some(error),
                                )
                                .await;
                            }
                        }
                        Some(
                            crate::account_move::AtWall::Stayed(Some(answer))
                            | crate::account_move::AtWall::Held(answer),
                        ) => {
                            let now = (seams.now_ms)();
                            crate::account_move::with_routing_answer(&mut error, answer, now);
                            if let Some(pause_on) = limited.pause_for_routing(
                                StepId(step_id),
                                now,
                                &error,
                                run_selection(seams, admission),
                            ) {
                                if !waited_for_routing(writer, &admission.run_id, step_id, None)
                                    .await?
                                {
                                    return pause(
                                        writer,
                                        seams,
                                        &admission.run_id,
                                        PauseReason::AccountLimit,
                                        Some(*error),
                                        Some(pause_on),
                                        None,
                                    )
                                    .await;
                                }
                            }
                        }
                        // A cancel ends the run as cancelled. A stop pauses it for the restart,
                        // whatever restart policy its send named, and the resume asks for this step
                        // again.
                        Some(crate::account_move::AtWall::Stopped) => {
                            if seams.cancel.is_cancelled() {
                                return finish(
                                    writer,
                                    seams,
                                    &admission.run_id,
                                    RunFinishReason::Cancelled,
                                )
                                .await;
                            }
                            return pause(
                                writer,
                                seams,
                                &admission.run_id,
                                PauseReason::Restart,
                                None,
                                None,
                                None,
                            )
                            .await;
                        }
                        // The step's costs so far stay recorded; only the reason changes.
                        Some(crate::account_move::AtWall::Ended(end)) => error = end,
                        Some(
                            crate::account_move::AtWall::Stayed(None)
                            | crate::account_move::AtWall::Ignored,
                        )
                        | None => {}
                    }
                }
                return close_out::finish_step_error(
                    writer,
                    &admission.run_id,
                    (seams.now_ms)(),
                    &error,
                    terminal_media.as_ref(),
                    &terminal_provider,
                    retries,
                )
                .await;
            }
        };
        // The step is answered, so nothing renders its request again. Its prompt is a copy of the
        // window's messages, which would otherwise stay in memory while the step's tools run.
        drop((opts, fallback_opts, live_before_apply));
        let hooks = hook_runtime(run_hooks.as_ref(), admission, seams);
        // The post-assistant hooks edit the answer's text before anything decides on it, so
        // the stop conditions, the record and the next request all see the edited answer.
        let mut step = step;
        // What streamed live, kept only when the answer can still change before it is stored.
        let streamed = (hooks.is_some() || finalizing).then(|| step.message.clone());
        let step_hooks = match hooks.as_ref() {
            Some(runtime) => {
                post_assistant(runtime, &admission.run_id, step_id, &mut step.message).await
            }
            None => None,
        };
        // The finalize step's answer is the run's last: calls the model made anyway are dropped
        // before anything records or decides on the answer, and it ends as a stop. A call the
        // provider cut goes with them.
        if finalizing {
            step.cuts.clear();
            step.message.content.retain(|block| {
                !matches!(block, broca_protocol::content::ContentBlock::ToolCall(_))
            });
            if step.finish_reason == FinishReason::ToolCalls {
                step.finish_reason = FinishReason::Stop;
            }
        }
        // Words that streamed live and won't be served are abandoned: the display lane is reset
        // and given the answer as it will be served. Both answers are compared as reads clean
        // them, since live words were cleaned too.
        let clean = writer.reply_cleaning();
        if streamed.is_some_and(|streamed| {
            live_reply::served(&streamed, clean) != live_reply::served(&step.message, clean)
        }) {
            let mid = display::step_mid(writer);
            let announce = seams.provider.announces_block_order();
            restream(
                display::Lanes::of(seams),
                &step.message,
                clean,
                mid.as_deref(),
                live_display,
                announce,
            )
            .await;
        }
        // The ordered lane announces exactly the message about to be stored, whatever happened
        // since the provider answered: a retry that withdrew an answer it then kept, a prefix a
        // continuation is stored after, an edit.
        display::settle_ordered(
            display::Lanes::of(seams),
            &step.message,
            clean,
            display::step_mid(writer).as_deref(),
            live_display,
            seams.provider.announces_block_order(),
        );
        // What the step records about the refusal fallback. A refusal after a completed tool
        // call commits as a tool step and arms the schedule.
        let refusal = route.committed(
            writer,
            &admission.model,
            &step.message,
            step.finish_reason == FinishReason::ContentFilter,
            step.served.served_model.as_deref(),
            client_fallback::commit_clock(seams),
        )?;
        if refusal.after_tool_use {
            step.finish_reason = FinishReason::ToolCalls;
        }
        // Which model each part of the step's usage counts under. The route's model is read
        // here because `Served::members` below moves the route into the step's fallback facts.
        let route_model = refusal.route.as_ref().map(|route| route.model.clone());
        let calls: Vec<ToolCall> = step.message.tool_calls().cloned().collect();
        let stop = stop_satisfied(&stop_when, completed_steps + 1, &step.message).cloned();
        let limiting = limiting_stop_satisfied(&stop_when, completed_steps + 1, &step.message);
        let now = (seams.now_ms)();
        // On a step the fallback model answered, the message is the fallback's.
        let assistant = Message::assistant_from(
            step.message.content.clone(),
            route.model(&admission.model).clone(),
        );
        // The step's whole usage, over every model that ran when the provider handed the
        // request on itself. When the tool-argument limit cut the reply, the stopped attempt
        // already recorded its usage. The reply still needs StepEnd to settle tools and continue.
        let whole = (!step.usage_owned_by_cut).then(|| step.served.total(step.usage));
        if step.usage_owned_by_cut {
            step.served.usage_iterations = None;
        }
        // The total across iterations, when it differs from the recorded usage.
        let total_usage = whole
            .map(|usage| step.served.total(usage))
            .filter(|total| Some(*total) != whole);
        let limits::CutCalls {
            records: cut,
            uncut,
            stop: output_limit,
        } = limits::CutCalls::prepare(
            writer,
            &admission.run_id,
            step_id,
            &step,
            &calls,
            &shown_tags,
            now,
        )
        .await?;
        let started = !cut.is_empty();
        writer
            .append(
                &[
                    Record::Assistant(Assistant {
                        run_id: admission.run_id.clone(),
                        step_id,
                        provider_message_id: step.message.message_id.clone(),
                        message: Arc::new(assistant),
                        usage: Some(whole.unwrap_or_default()),
                        written_at_ms: Some(now),
                        last_content_at_ms: None,
                        tags_v1: None,
                        budget_finalize: finalizing.then_some(true),
                        pruned: Vec::new(),
                        fallback_reasoning: route.fallback_reasoning(&step.message.content),
                    }),
                    Record::StepEnd(StepEnd {
                        run_id: admission.run_id.clone(),
                        step_id,
                        usage: whole,
                        finish_reason: Some(step.finish_reason),
                        retries_used: step.retries_used,
                        service_tier_used: step.served.service_tier_used.clone(),
                        speed_used: step.served.speed_used.clone(),
                        call_count: calls.len() as u32,
                        fallback: (step.served.members(refusal)?).map(Into::into),
                        hooks: (step_hooks).map(Into::into),
                        budget_finalize: finalizing.then_some(true),
                        total_usage,
                        stop_met: stop.is_some().then_some(true),
                        limiting_stop_met: limiting.then_some(true),
                        estimated: Vec::new(),
                        stopped: None,
                        by_model: whole.map_or_else(Vec::new, |usage| {
                            step.served.shares(admission, route_model.as_ref(), usage)
                        }),
                    }),
                ]
                .into_iter()
                .chain(cut)
                .collect::<Vec<_>>(),
                calls.is_empty(),
            )
            .await?;
        *live_display = display::LiveDisplay::default();
        let raw = step.served.raw_finish_reason.as_deref();
        if limits::reasoning_deadline_exceeded(&admission.render_config, raw) {
            let limit = limits::RunLimit::ReasoningDeadline;
            return limits::stop(writer, seams, &admission.run_id, limit).await;
        }
        if output_limit {
            return limits::stop(writer, seams, &admission.run_id, limits::RunLimit::Output).await;
        }
        if !started {
            if let Some(period) = limits::tool_loop(writer, uncut.first())? {
                return limits::stop(
                    writer,
                    seams,
                    &admission.run_id,
                    limits::RunLimit::ToolLoop(period),
                )
                .await;
            }
        }
        if let Some(ctx) = compaction {
            crate::compaction::notice_for_route(
                writer,
                admission,
                seams,
                ctx,
                episodes.signed_floor,
                Some(&episodes),
                route_model.is_some(),
            )
            .await?;
        }
        if calls.is_empty() {
            // A message steered in during the step makes the run take one more step, unless a
            // stop condition that limits the run was met. Otherwise the run ends here.
            let end = run_end(
                writer,
                &admission.run_id,
                RunFinishReason::Completed,
                (seams.now_ms)(),
            );
            let run_id = admission.run_id.clone();
            let mut end = Some(end);
            // A completed run admitted with structured output records what it produced with its
            // end: a `final_text` run its answer's text, a `submit_tool` run that never called
            // `submit_result` nothing.
            let mut produced = structured.as_ref().map(|frozen| {
                let text = (frozen.mode == broca_protocol::structured_output::Mode::FinalText)
                    .then(|| broca_core::structured_output::joined_text(&step.message));
                structured_result(
                    &run_id,
                    broca_protocol::structured_output::result(
                        frozen,
                        true,
                        None,
                        text.as_deref(),
                        Vec::new(),
                    ),
                )
            });
            let appended = writer
                .append_with(
                    &mut |_, operations, _| {
                        let run = operations.run.as_ref().expect("a run is active");
                        // The finalize step is the run's last, whatever was steered in.
                        let extends = !finalizing
                            && run.natural_end.is_some_and(|end| end.extendable)
                            && run.pending_messages() > 0;
                        if extends {
                            return Vec::new();
                        }
                        let mut batch = placed_copies(operations, &run_id);
                        batch.extend(produced.take());
                        batch.extend(end.take());
                        batch
                    },
                    true,
                )
                .await?;
            if appended.is_empty() {
                continue;
            }
            return Ok(finished(writer, RunFinishReason::Completed));
        }
        // A `submit_tool` run ends at the step that calls `submit_result`, before anything is
        // dispatched or a stop condition is weighed. A `submit_result` call the provider cut
        // isn't counted: it keeps its error, and the model can call it again.
        if let Some(frozen) = structured.as_ref() {
            let rejected: Vec<ToolResult> = step
                .cuts
                .iter()
                .map(|garbage| error_result(&garbage.tool_call_id, ""))
                .collect();
            if let Some(submit) =
                broca_core::structured_output::counted_submit(frozen, &step.message, &rejected)
            {
                let pending = PendingSubmit {
                    step_id,
                    calls: calls.clone(),
                    submit,
                    started,
                    answered: step
                        .cuts
                        .iter()
                        .map(|garbage| garbage.tool_call_id.clone())
                        .collect(),
                };
                return submitted(writer, seams, &admission.run_id, frozen, &pending).await;
            }
        }
        if let Some(stop) = stop {
            return hard_stop(
                writer,
                seams,
                &admission.run_id,
                step_id,
                &uncut,
                started,
                &stop,
            )
            .await;
        }
        // A caller's cancel that arrived after the model's answer refuses the batch before any
        // call is gated, so no pre-tool hook runs and the plane is never told. A stop, or an
        // accepting drain, pauses the run there for the restart, which sends the calls then.
        if seams.cancel.is_cancelled() {
            return stopped_batch_in(
                writer,
                seams,
                &admission.run_id,
                step_id,
                &uncut,
                true,
                !started,
            )
            .await;
        }
        if seams.stop.is_cancelled() || seams.is_accepting_drain() {
            return pause_before_batch(writer, seams, admission).await;
        }
        // A plan applied during the run changes the admission and can move the signed floor, so
        // each batch reports under its own step's.
        let changes = crate::compaction::Changes::of(admission, seams, episodes.signed_floor)
            .map(|changes| changes.sharing(compaction));
        match batch(
            writer,
            seams,
            admission,
            step_id,
            &step_guard,
            &shown_tags,
            &calls,
            &uncut,
            &[],
            &manifest,
            hooks.as_ref(),
            !step.cuts.is_empty(),
            warming.as_ref(),
            changes.as_ref(),
            admission.compaction_plan_version.is_some(),
            &mut sends_read,
        )
        .await?
        {
            BatchOutcome::Closed => {}
            BatchOutcome::Held(finished) | BatchOutcome::Stopped(finished) => return Ok(finished),
            BatchOutcome::Cancelled(closed) => {
                let finished =
                    finish(writer, seams, &admission.run_id, RunFinishReason::Cancelled).await?;
                withdraw(seams, &closed).await;
                return Ok(finished);
            }
        }
    }
}

/// Stores the run's setup parts and appends its start and input as one durable batch.
/// Writes a fresh run's start; returns the seq of its `RunStart` record.
/// `value` as JSON, or `None` when there is none.
fn to_value<T: serde::Serialize>(value: Option<&T>) -> Result<Option<Value>, LoopError> {
    value
        .map(serde_json::to_value)
        .transpose()
        .map_err(|e| LoopError::Parts(e.to_string()))
}

/// The session's refusal-fallback schedule the run carries: only under the same model and within
/// a day of its last change.
fn refusal_schedule<W: Writer>(
    writer: &W,
    admission: &Admission,
) -> Result<Option<Value>, LoopError> {
    broca_core::refusal_fallback::on_episode_admitted(
        crate::refusal::schedule(writer)?,
        &admission.model,
        admission.ts_ms,
    )
    .map(serde_json::to_value)
    .transpose()
    .map_err(|e| LoopError::Parts(e.to_string()))
}

/// Writes the run's start, naming the setup parts [`store_setup`] stored. `refusal_schedule` is
/// what [`refusal_schedule`] decided. `checkpoint` is the highest part number the session has
/// shown ([`shown_high`]), which the run's computed numbering continues after. `enrolled` is the
/// record of the session's move onto the current compaction contract when this run makes it,
/// which its start's batch carries, and `last`, a pause or end the run starts with.
async fn admit<W: Writer>(
    writer: &mut W,
    admission: &Admission,
    setup: Setup,
    refusal_schedule: Option<Value>,
    checkpoint: u64,
    enrolled: Option<broca_session_store::record::CompactionEnrolled>,
    last: Option<Record>,
) -> Result<u64, LoopError> {
    let Setup {
        parts: setup,
        manifest_rest,
        hooks_manifest,
        render_identity,
    } = setup;
    let tool_names = admission
        .tools
        .iter()
        .map(|tool| tool.name.clone())
        .collect();
    let mut config = serde_json::Map::new();
    if writer.admit_mid_run_apply() || mid_run::declared(writer.operations()) {
        config.insert("mid_run_apply".into(), json!(true));
    }
    config.insert("tool_choice".into(), json!(admission.tool_choice));
    config.insert("generation".into(), json!(admission.generation));
    if let Some(limit) = admission.asked_context_limit {
        config.insert("asked_context_limit".into(), json!(limit));
    }
    if admission.routed_limits {
        config.insert("routed_limits".into(), json!(true));
        if let Some(limits) = &admission.route_limits {
            config.insert("route_limits".into(), json!(limits));
        }
    }
    if !admission.provider_options.is_null() {
        config.insert(
            "provider_options".into(),
            admission.provider_options.clone(),
        );
    }
    // A plan that asks for part numbers in the model's view freezes that on the run, as today.
    if frozen_render_tags(admission) {
        config.insert("render_tags".into(), json!(true));
    }
    // Computed tag rules start after the highest number the session has shown.
    config.insert("computed_tags".into(), json!({ "checkpoint": checkpoint }));
    config.insert("context_epoch".into(), json!(0));
    if !admission.stop_when.is_empty() {
        config.insert("stop_when".into(), json!(admission.stop_when));
    }
    if let Some(budget) = &admission.budget {
        config.insert("budget".into(), json!(budget));
    }
    if admission.account_limit_pause {
        config.insert("account_limit_pause".into(), json!(true));
    }
    // The members the current run config serializes only when set.
    for (key, value) in [
        (
            "turn_directives_v1",
            to_value(admission.directives.as_ref())?,
        ),
        ("work_class", to_value(admission.work_class.as_ref())?),
        ("account_route", to_value(admission.account_route.as_ref())?),
        (
            "served_provider",
            to_value(admission.served_provider.as_ref())?,
        ),
        ("trust_id", to_value(admission.trust_id.as_ref())?),
        ("variant", to_value(admission.variant.as_ref())?),
        (
            "context_management",
            to_value(admission.context_management.as_ref())?,
        ),
        (
            "tools_were_omitted",
            admission.tools_were_omitted.then_some(json!(true)),
        ),
    ] {
        if let Some(value) = value {
            config.insert(key.into(), value);
        }
    }
    let mut choices = serde_json::Map::new();
    choices.insert("config".into(), Value::Object(config));
    if !admission.transport.is_empty() {
        choices.insert("transport".into(), json!(admission.transport));
    }
    if let Some(hooks) = hooks_manifest {
        choices.insert(broca_session_store::record::HOOKS_MANIFEST.into(), hooks);
    }
    if let Some(rest) = manifest_rest {
        choices.insert("manifest".into(), rest);
    }
    let mut record = serde_json::Map::new();
    if let Some(version) = admission.marker_order_version {
        record.insert("marker_order_version".into(), json!(version));
    }
    if let Some(sent_by) = to_value(admission.send.sent_by.as_ref())? {
        record.insert("sent_by".into(), sent_by);
    }
    choices.insert("record".into(), Value::Object(record));
    let mut records = Vec::new();
    if writer.operations().setup_changed(&setup, &admission.model) {
        records.push(Record::SetupStub(SetupStub {
            parts: setup.clone(),
            model: admission.model.clone(),
            tool_names,
            render_key: Some(
                crate::parts::render_key(&admission.render_config).map_err(LoopError::Parts)?,
            ),
        }));
    }
    let message_marks = to_value(admission.send.message_marks.as_ref())?;
    records.push(Record::RunStart(Box::new(RunStart {
        imported_ids: None,
        render_identity,
        named_speaker: broca_session_store::record::marks_name_speaker(message_marks.as_ref()),
        kept_notice: broca_session_store::record::marks_kept_notice(message_marks.as_ref()),
        message_marks,
        run_id: admission.run_id.clone(),
        model: admission.model.clone(),
        setup,
        renderer_version: admission.renderer_version,
        submission_id: admission.send.submission_id.clone(),
        send_id: admission.send.send_id.clone(),
        request_identity_digest: admission.send.request_identity_digest.clone(),
        ts_ms: admission.ts_ms,
        written_at_ms: admission.written_at_ms,
        session_class: admission.send.session_class.clone(),
        retention_secs: admission.send.retention_secs,
        title: admission.send.title.clone(),
        context_limit: admission.context_limit,
        service_tier: admission.service_tier.map(|tier| tier.as_str().to_owned()),
        route_decision_id: admission.route_decision_id.clone(),
        compaction_plan_version: admission.compaction_plan_version,
        auth_selection: admission
            .auth_selection
            .as_ref()
            .map(serde_json::to_value)
            .transpose()
            .map_err(|e| LoopError::Parts(e.to_string()))?,
        run_choices: Some(Value::Object(choices)),
        origin: Some(json!({ "kind": "fresh" })),
        principal: to_value(admission.send.principal.as_ref())?,
        scope: to_value(admission.send.scope.as_ref())?,
        hooks: to_value(admission.send.hooks.as_ref())?,
        keep_warm: admission
            .keep_warm
            .as_ref()
            .map(serde_json::to_value)
            .transpose()
            .map_err(|e| LoopError::Parts(e.to_string()))?,
        on_restart: admission
            .on_restart
            .map(serde_json::to_value)
            .transpose()
            .map_err(|e| LoopError::Parts(e.to_string()))?,
        seeded: None,
        refusal_schedule,
    })));
    for message in &admission.input {
        records.push(Record::Input(Input {
            media: Vec::new(),
            run_id: admission.run_id.clone(),
            placement: Placement::RunInput,
            message: Arc::new(message.clone()),
            written_at_ms: admission.written_at_ms,
            submission_id: None,
            notice: None,
            tags_v1: None,
            receipt_seq: None,
            pruned: Vec::new(),
        }));
    }
    records.extend(plan_notes::change_records(admission, writer));
    // So is the session's enrollment, in the same batch as the start that moves it onto the
    // contract: once the batch commits, the session is enrolled for good.
    if let Some(enrolled) = enrolled {
        records.push(Record::CompactionEnrolled(enrolled));
    }
    // And the storage policy the send freezes: the batch that holds the send holds its policy.
    if let Some(policy) = &admission.send.retention_policy {
        records.push(Record::Retention(broca_session_store::record::Retention {
            event: broca_session_store::record::RetentionEvent::Set,
            at_ms: admission.written_at_ms.or(admission.ts_ms).unwrap_or(0),
            policy: Some(policy.clone()),
        }));
    }
    records.extend(last);
    // The start's seq is the one the batch took, which a writer shared with the session actor
    // knows only once it is appended.
    let position = records
        .iter()
        .position(|record| matches!(record, Record::RunStart(_)))
        .expect("the batch holds the run's start") as u64;
    if crate::repetition::requires_cycle_guidance(&admission.render_config) {
        writer.require_cycle_guidance().await?;
    }
    // A persistent run's start carries the mode in its render config, which only a build that
    // reads `record-fields/v8` resumes as it ran.
    if persistent::holds_mode(admission) {
        writer.require_persistent_reasoning().await?;
    }
    let first = writer.append(&records, true).await?;
    Ok(first + position)
}

mod shown_tags;
use shown_tags::shown_high;

mod episodes;
use episodes::render_episodes;

mod end_notice;
use end_notice::tell_run_end;

/// Each step reuses the run's cutoff even if a seal changes the visible episode list.
async fn render_history<W: Writer>(
    writer: &W,
    parts: &dyn Parts,
    floors: &mut ToolSetCache,
    mid_run: Option<&crate::writer::StepBoundary>,
) -> Result<RenderHistory, LoopError> {
    Box::pin(signed_floor::render_history(writer, parts, floors, mid_run)).await
}

pub(crate) mod signed_floor;
pub use signed_floor::{signed_floor, ToolSetCache};

/// The request for step `step_id`: the conversation as the folds hold it, under the run's
/// frozen settings, with the render inputs the run loop gives a request: each message's
/// position, its part numbers under the run's tag rules, and the run's place in the prompt.
/// `enrollment` is what the session's move onto the current compaction contract decided about
/// the messages placed before it, which a request on the contract renders them by. A compacted
/// run on the contract passes the stored prompt it already brought up to date, `kept`, instead of
/// the request's prompt holding a copy of the window: the request's prompt
/// is the one the compaction provider's view renders from it (`compaction::prepare`).
#[allow(clippy::too_many_arguments)]
fn call_options<W: Writer>(
    writer: &W,
    admission: &Admission,
    tools: &Arc<Vec<Tool>>,
    episodes: &Arc<RenderHistory>,
    run_rules: &[RunTagRules],
    session_address: Option<String>,
    step_id: u64,
    compacted: bool,
    defer_media_tags: bool,
    enrollment: Option<&broca_session_store::session::EnrollmentOverlay>,
    kept: Option<&mut crate::compaction::prompt::KeptPrompt>,
    whole: Option<&broca_session_store::fold::conversation::Conversation>,
) -> Result<CallOptions, LoopError> {
    let contract = admission.compaction_plan_version.is_some();
    let conversation = whole.unwrap_or_else(|| writer.conversation());
    let overflow = |_| LoopError::Unsupported("part numbers past the numbering limit");
    let kept = kept.filter(|_| contract && compacted);
    let mut prompt = match kept {
        Some(_) => Vec::new(),
        // A session on the current compaction contract renders its numbers from the entries.
        None if contract => {
            crate::compaction::prompt::taken(conversation.messages.len());
            crate::compaction::prompt::contract_prompt(
                conversation,
                episodes,
                enrollment,
                crate::repetition::after_input(&admission.render_config),
                &writer.session_id(),
            )?
        }
        None => {
            // The request's one copy of the window, which the render inputs below are written into.
            let mut prompt: Vec<Message> = conversation
                .held_messages()
                .map_err(crate::compaction::not_held)?
                .iter()
                .map(|message| Message::clone(message))
                .collect();
            // Off the compaction contract, a ride renders into its result's copy here, before
            // anything else edits the results. On the contract, the entries render it.
            crate::entries::render_rides(&mut prompt, conversation, rides_after_results(admission));
            crate::repetition::repetition_guidance(
                &mut prompt,
                episodes,
                conversation.window_start() - 1,
                conversation.window_repetition.as_ref(),
                crate::repetition::after_input(&admission.render_config)
                    .then_some((conversation, writer.session_id())),
            )?;
            // Each message keeps its place in the session, which the window starts after once
            // history is sealed: the window's first message has the 0-based position
            // `window_start - 1`.
            let first = conversation.window_start() - 1;
            for (index, message) in prompt.iter_mut().enumerate() {
                message.ordinal = Some(first + index as u64);
            }
            // A session on the established layout numbers each run's messages by that run's
            // frozen rules, in the order they were placed, and renders them in place.
            number_runs(&mut prompt, run_rules).map_err(overflow)?;
            prompt
        }
    };
    // A session that enrolled sends none of the global system messages it carried before (its
    // stored prompt holds an empty placeholder for each, see
    // `compaction::prompt::contract_prompt`), and each run's place moves past them. Otherwise
    // the request shares the run's episode list rather than copying it, as a compacted run
    // shares the one its stored prompt keeps.
    let episodes = match (kept, contract, enrollment) {
        (Some(kept), _, _) => kept.request_episodes(episodes, enrollment),
        (None, true, Some(enrollment)) => {
            let mut translated = episodes.episodes.clone();
            crate::enroll::translate_episodes(&mut translated, enrollment);
            // The floor is an ordinal, which leaving suppressed messages out doesn't move.
            Arc::new(RenderHistory {
                signed_floor: episodes.signed_floor,
                ..RenderHistory::from(translated)
            })
        }
        _ => Arc::clone(episodes),
    };
    if !contract && defer_media_tags {
        // The provider's media renderer tags a message holding media itself, on its own copy of
        // the request, after preparing that message's media (see `defer_media_tags` above).
        let render = frozen_render_tags(admission);
        for message in prompt.iter_mut() {
            if !broca_session_store::session::message_media(message).is_empty() {
                continue;
            }
            if render {
                render_tags_into(
                    std::slice::from_mut(message),
                    TagRendering::for_render_config(&admission.render_config),
                );
            } else {
                clean_computed_into(std::slice::from_mut(message));
            }
        }
    } else if !contract && frozen_render_tags(admission) {
        // A run frozen with part numbers in the model's view sends user and tool-result text with
        // its numbers in front.
        render_tags_into(
            &mut prompt,
            TagRendering::for_render_config(&admission.render_config),
        );
    } else if !contract {
        clean_computed_into(&mut prompt);
    }
    let mut opts = CallOptions::new(prompt);
    opts.marker_order_version = admission.marker_order_version;
    opts.render_episodes = episodes;
    opts.tools = Arc::clone(tools);
    opts.tool_choice = Arc::new(admission.tool_choice.clone());
    opts.response_format = Arc::clone(&admission.response_format);
    opts.generation = Arc::new(admission.generation.clone());
    opts.provider_options = Arc::new(admission.provider_options.clone());
    opts.target_model = Some(admission.model.clone());
    opts.step_context = Some(StepContext {
        run_id: admission.run_id.clone(),
        step_index: step_id,
        session_address,
        credential_id: admission
            .auth_selection
            .as_ref()
            .map(|selection| selection.credential_id.clone()),
        account_ref: admission
            .auth_selection
            .as_ref()
            .and_then(|selection| selection.account_ref.clone()),
        max_output_tokens: None,
    });
    // A run with a compaction provider renders its prompt from the provider's view
    // (`compaction::prepare`), which starts from these options.
    if !contract || compacted {
        return Ok(opts);
    }
    // On the current compaction contract, a request renders from the entries: text delivered with
    // a tool result is added to the result's copy, and the system text goes above the conversation.
    // This render copies the stored prompt rather than rendering through a view's plan, so the
    // placeholders the prompt holds for the global system messages an enrollment suppressed
    // (`compaction::prompt::contract_prompt`) come out of it.
    let mut window = broca_session_store::session::window_entries(conversation, 1, usize::MAX)
        .map_err(crate::compaction::not_held)?;
    crate::entries::join_window_turns(conversation, &mut window, |_| None)
        .map_err(crate::compaction::not_held)?;
    let entries = broca_session_store::session::EnrollmentOverlay::serve(enrollment, window)
        .iter()
        .map(crate::entries::project)
        .collect::<Result<Vec<_>, _>>()
        .map_err(LoopError::Parts)?;
    let mut rides = crate::entries::ride_envelopes(conversation);
    rides.set_after_results(rides_after_results(admission));
    let mut prompt = broca_core::compaction_v2::render::deliveries_only_with_rides(
        &opts.prompt,
        &entries,
        &rides,
    )
    .map_err(LoopError::Parts)?;
    if let Some(enrollment) = enrollment {
        crate::enroll::without_suppressed(&mut prompt, enrollment);
    }
    let opts = broca_core::compaction_v2::render::options(&opts, prompt);
    broca_core::compaction_v2::systems::view(opts, &admission.global_system)
        .map_err(LoopError::Parts)
}

struct Step {
    message: AssistantMessage,
    usage: Usage,
    usage_owned_by_cut: bool,
    finish_reason: FinishReason,
    /// The retries made inside the step's provider calls. What the loop itself sends again under
    /// another account, model or form isn't one of them, unless `client_fallback` sent it.
    retries_used: u32,
    served: Served,
    cuts: Vec<broca_protocol::provider::ToolArgsTrailingGarbage>,
    /// Why the provider refused the step and how it may be retried, on a refused step.
    refusal: Option<broca_protocol::provider::RefusalStop>,
}

enum StepFailure {
    Cancelled,
    /// broca restarts, and the step waited for a network with no request out.
    Restarted,
    /// A fallback retry the provider never sent (only a refused step's retry can be one).
    NotSent,
    /// The step failed, after this many retries. `limited` is its last attempt the provider
    /// refused because the account's limit was reached, with its record's seq: the evidence a
    /// timed pause on the same account may rest on.
    Error(
        Box<ProviderError>,
        u32,
        Option<Box<FailedAccountLimitAttempt>>,
    ),
}

use broca_core::account_limit_pause::FailedAccountLimitAttempt;

/// How a tool batch ended.
enum BatchOutcome {
    /// Every call has a durable outcome; the run proceeds to its next step boundary.
    Closed,
    /// Only calls a provider holds were still waiting, so the run paused for their late
    /// results.
    Held(Finished),
    /// The caller cancelled while a provider held calls: they were closed and the run must end
    /// cancelled, then ask each provider to withdraw its call.
    Cancelled(Vec<ProviderHeldReply>),
    /// The batch closed and the run ended with it: a stop or the caller's cancel cut a pre-tool
    /// hook short, or the run's scope ended and stayed so while the batch waited for it.
    Stopped(Finished),
}

/// Dispatches one assistant message's tool calls and records every result. `planned` is every
/// call the message asked for, which the plane is told of; `calls` are the ones still to be
/// answered, all of them unless the batch is resumed. `known` names those that already have
/// intents; every other call gets its intent here. Once the batch's results are durable, and
/// once a held call's result is, `changes` tells the compaction provider, when the run has it.
#[allow(clippy::too_many_arguments)]
async fn batch<W, P, T>(
    writer: &mut W,
    seams: &Seams<'_, P, T>,
    admission: &Admission,
    step_id: u64,
    guard: &broca_core::tool_plane::ToolOpenGuard,
    // The part numbers the step's request showed, which the batch's start records.
    shown_tags: &[broca_session_store::record::TagRange],
    planned: &[ToolCall],
    calls: &[ToolCall],
    known: &[Known],
    manifest: &ToolManifest,
    hooks: Option<&broca_core::hooks::HookRuntime<'_>>,
    started: bool,
    warming: Option<&Warming<'_>>,
    changes: Option<&crate::compaction::Changes<'_>>,
    // Whether the session is on the compaction contract, which picks a ride's carrier.
    contract: bool,
    // What the run has read of the queue's ordered sends (see [`OrderedSendsRead`]).
    sends_read: &mut OrderedSendsRead,
) -> Result<BatchOutcome, LoopError>
where
    W: Writer,
    P: Provider,
    T: ToolPlane,
{
    let _progress = live_step::Tools::start(seams.step_progress.as_ref());
    let run_id = admission.run_id.as_str();
    let batch_id = format!("{run_id}-b{step_id}");
    let ctx = BatchCtx {
        batch_id: BatchId(batch_id.clone()),
        bind: seams.bind.clone(),
        run_id: RunId(run_id.into()),
        scope: admission.send.scope.clone(),
        // A result keeps only media captured here for that exact call (`checked`).
        media_capture: writer.media(),
    };
    // The plane learns of the batch first, so it can say where each call goes; the intents then
    // record that, with each call's key, before anything is sent. A plane that refuses the batch
    // leaves every call unsent, with a terminal saying why.
    let is_held = |call: &ToolCall| {
        known
            .iter()
            .any(|known| known.id == call.tool_call_id && known.held.is_some())
    };
    // A batch that gave up the run's scope before a crash sends nothing more, even if the scope is
    // back by now.
    let given_up = if started {
        recorded_scope_end(writer, admission).await?
    } else {
        None
    };
    // Late results need no route, so they are taken whatever has become of the run's scope.
    let sends_nothing =
        (given_up.is_some() || calls.iter().all(is_held)).then(|| guard.clone().sending_nothing());
    let refusal = seams
        .tools
        .batch_started_guarded(
            &ctx,
            planned,
            manifest,
            sends_nothing.as_ref().unwrap_or(guard),
        )
        .await
        .err();
    use broca_core::tool_plane::ToolPlaneError;
    // An unscoped run can use a scoped tool route without itself owning that scope.
    // Losing that route does not end the run.
    let scope_end = given_up.or_else(|| {
        ctx.scope.as_ref()?;
        let refused = refusal.as_ref()?.ended_scope_reason()?;
        Some(refused.to_owned())
    });
    // A stop or a drain that cut the plane's wait short leaves a resumed batch as it is, on the
    // calls that providers hold; a new batch pauses below, before any of it is written.
    if refusal.is_some() && scope_end.is_none() && calls.iter().any(is_held) && is_stopping(seams) {
        let reason = PauseReason::ToolHeld;
        return pause(writer, seams, run_id, reason, None, None, Some(&ctx))
            .await
            .map(BatchOutcome::Stopped);
    }
    let drained = scope_end
        .as_ref()
        .map(|reason| ToolPlaneError::ScopeDrained {
            reason: reason.clone(),
        });
    // A resumed batch runs in the order its first dispatch did. Only its unanswered calls are
    // given here, and the call that made it sequential may already be answered; a held call
    // recorded whether later calls wait for it, and they still do.
    let sequential = known.iter().any(|known| known.held_sequential)
        || calls.iter().any(|call| {
            manifest
                .get(&call.tool_name)
                .is_some_and(|tool| tool.execution_mode == ExecutionMode::Sequential)
        });
    let known_of = |call: &ToolCall| known.iter().find(|known| known.id == call.tool_call_id);
    // The policy may narrow a call's input, so the batch works from its own copy of the calls. A
    // call a resume already knows goes out with the input its intent recorded.
    let mut calls = calls.to_vec();
    for call in &mut calls {
        if let Some(args) = known_of(call).and_then(|known| known.args.clone()) {
            call.input = args.into();
        }
    }
    // A batch that already started may plan only some of its calls again, as a resume does with
    // the ones still to be answered. When an id's first planned copy already has its result, a
    // copy of it planned here is a repeat: only the first copy is ever sent, and the session
    // reads a later copy's intent as one never sent, so sending it could send it twice.
    let answered_first: std::collections::HashSet<ToolCallId> = run_state(writer)
        .open_batch
        .as_ref()
        .filter(|_| started)
        .map(|batch| {
            (0..batch.calls.len())
                .filter(|&position| {
                    batch.state(position) == CallState::Terminated
                        && (0..position).all(|earlier| batch.id(earlier) != batch.id(position))
                })
                .map(|position| batch.id(position).clone())
                .collect()
        })
        .unwrap_or_default();
    let removed = removed_tools(
        writer.operations(),
        &admission.mid_run.removed_tools,
        manifest,
    );
    let clock_now_ms = persistent::serves_clock(admission).then(|| (seams.now_ms)());
    let Some(mut plans) = plan_calls(
        &mut calls,
        known,
        drained.as_ref().or(refusal.as_ref()),
        manifest,
        seams.approval,
        hooks,
        (run_id, step_id),
        &removed,
        &answered_first,
        clock_now_ms,
    )
    .await?
    else {
        // A pre-tool hook was cut short, so nothing of the batch was written or sent. The
        // plane, told of the batch above, is told it ended; the batch then closes as a stop
        // before gating closes it. A resumed batch already has records of its own, which that
        // close-out would repeat.
        let _ = seams.tools.batch_finished(&ctx).await;
        if started || !known.is_empty() {
            return Err(LoopError::Unsupported(
                "a pre-tool hook cut short by a stop in a resumed batch",
            ));
        }
        let cancelled = seams.cancel.is_cancelled();
        return stopped_batch(writer, seams, run_id, step_id, planned, cancelled)
            .await
            .map(BatchOutcome::Stopped);
    };
    let calls = &calls[..];
    if let Some(reason) = &scope_end {
        leave_clock_calls(&mut plans, calls, &[], reason, (seams.now_ms)());
    }
    let route_facts = dispatch::route_facts(manifest, planned);
    let recorded_targets = dispatch::recorded_targets(
        writer,
        known,
        &route_facts,
        refusal.is_some(),
        manifest.has_routed_tools(),
    )
    .await?;
    let session = writer.session_id();
    let now = (seams.now_ms)();
    let mut prepared = Vec::with_capacity(calls.len());
    for (call, plan) in calls.iter().zip(&plans) {
        let intent = match plan {
            CallPlan::Dispatch(_) if known_of(call).is_none() => {
                let original = dispatch::original_input(manifest, planned, call);
                Some((
                    canonical(&(call.input).parse())
                        .map_err(LoopError::Parts)?
                        .1,
                    (original != Some(&call.input)).then(|| call.input.clone()),
                    seams.tools.dispatch_target(&ctx, &call.tool_call_id),
                    seams
                        .tools
                        .dispatch_schema_pin(&ctx, &call.tool_call_id, &call.tool_name),
                ))
            }
            // A new sleep's intent is written when the sleep starts (`persistent::sleeps`).
            _ => None,
        };
        prepared.push(intent);
    }
    let dispatching = plans
        .iter()
        .any(|plan| matches!(plan, CallPlan::Dispatch(_) | CallPlan::Sleep { .. }));
    // A runner-owned clock answer with no sleep before it in the message runs with the batch's
    // start; one after a sleep waits for it (`persistent::sleeps`).
    let mut slept = false;
    let clock_now: Vec<bool> = plans
        .iter()
        .map(|plan| {
            slept |= matches!(plan, CallPlan::Sleep { .. });
            !slept && matches!(plan, CallPlan::Clock { .. })
        })
        .collect();
    // A batch that sends nothing closes in this barrier, and delivers queued sends with its
    // results there; one that sends reads them again when its answers are in.
    let ordered = if dispatching {
        Default::default()
    } else {
        Box::pin(ordered_sends(writer, sends_read)).await?
    };
    let system_after = system_after_results(seams.provider);
    // The write that closes such a batch also ends a run whose scope is gone. The plane hears
    // first that the batch is over, since a person's cancel until then still decides the end.
    let ended = if scope_end.is_some() && !dispatching {
        let _ = seams.tools.batch_finished(&ctx).await;
        Some(scope_ended_record(writer, seams, run_id)?)
    } else {
        None
    };
    let (finish, mut end) = ended.unzip();
    let mut deferred = false;
    let written = writer
        .append_with(
            &mut |conversation, operations, first_seq| {
                // Routing and hooks can await. Check again at the barrier that commits
                // this batch to dispatch, before writing any new call intent.
                let cut_short = refusal.is_some() && is_stopping(seams);
                if known.is_empty() && (seams.is_accepting_drain() || cut_short) {
                    deferred = true;
                    return Vec::new();
                }
                let mut records = Vec::with_capacity(calls.len() + 1);
                if !started {
                    records.push(Record::BatchStart(BatchStart {
                        run_id: run_id.into(),
                        batch_id: batch_id.clone(),
                        step_id,
                        planned: planned
                            .iter()
                            .map(|call| call.tool_call_id.clone())
                            .collect(),
                        mid: None,
                        shown_tags: shown_tags.to_vec(),
                    }));
                }
                for (((call, plan), intent), clock_now) in
                    calls.iter().zip(&plans).zip(&prepared).zip(&clock_now)
                {
                    match (plan, intent) {
                        (CallPlan::Clock { result }, _) if *clock_now => terminal_with_reason(
                            &mut records,
                            run_id,
                            &batch_id,
                            result.clone(),
                            CallOutcome::Completed,
                            None,
                            Some(now),
                        ),
                        (
                            CallPlan::Dispatch(hooks),
                            Some((digest, args, module_id, schema_pin)),
                        ) => {
                            // The key names the durable intent, so a late result or withdrawal
                            // finds this call. Restoring an older backup can reuse a sequence
                            // in the same session while the provider still holds the old key.
                            let seq = first_seq + records.len() as u64;
                            records.push(Record::ToolIntent(ToolIntent {
                                run_id: run_id.into(),
                                batch_id: batch_id.clone(),
                                tool_call_id: call.tool_call_id.clone(),
                                tool_name: Some(call.tool_name.clone()),
                                module_id: module_id.clone(),
                                args_digest: *digest,
                                args: args.clone(),
                                call_key: Some(format!("{session}:{seq}")),
                                approval_digest: None,
                                dispatched_at_ms: Some(now),
                                schema_pin: (schema_pin.as_ref().map(|pin| {
                                    serde_json::to_value(pin).expect("a pin serializes")
                                }))
                                .map(Into::into),
                                hooks: (hooks.clone()).map(Into::into),
                                key_derived: None,
                                tool_route: route_facts.get(&call.tool_call_id).map(|fact| {
                                    serde_json::to_value(fact)
                                        .expect("route fact serializes")
                                        .into()
                                }),
                                wake_at_ms: None,
                            }));
                        }
                        (CallPlan::NoDispatch(reason, hooks), _) => {
                            no_dispatch(
                                &mut records,
                                run_id,
                                &batch_id,
                                &call.tool_call_id,
                                reason,
                                hooks.clone(),
                                now,
                            );
                        }
                        (
                            CallPlan::HookTerminal {
                                result,
                                reason,
                                hooks,
                            },
                            _,
                        ) => hook_terminal(
                            &mut records,
                            run_id,
                            &batch_id,
                            result.clone(),
                            reason.clone(),
                            hooks.clone(),
                            now,
                        ),
                        // A batch that sends nothing records its other terminals in the same
                        // barrier; one that sends records them with the answers.
                        (CallPlan::Synthetic { result, reason }, _) if !dispatching => {
                            terminal_with_reason(
                                &mut records,
                                run_id,
                                &batch_id,
                                result.clone(),
                                CallOutcome::Completed,
                                reason.clone(),
                                Some(now),
                            );
                        }
                        _ => {}
                    }
                }
                if !dispatching {
                    records.push(Record::BatchEnd(BatchEnd {
                        run_id: run_id.into(),
                        batch_id: batch_id.clone(),
                    }));
                    // Queued sends ride on the batch's results in the barrier that closes it,
                    // after its end.
                    let rides = tool_batch_deliveries(
                        conversation,
                        operations,
                        &records,
                        &ordered,
                        run_id,
                        contract,
                        system_after,
                        now,
                    );
                    records.extend(rides);
                    // The budget firings the step's calls made due go in the barrier that
                    // closes its batch.
                    let placing = closing_places(conversation);
                    let firings = crate::budget::due(
                        conversation,
                        operations,
                        first_seq,
                        records.len(),
                        placing,
                    );
                    records.extend(firings);
                    if let Some(end) = end.take() {
                        records.extend(placed_copies(operations, run_id));
                        records.push(end);
                    }
                }
                records
            },
            true,
        )
        .await?;
    if finish.is_none() && (deferred || !dispatching) {
        let _ = seams.tools.batch_finished(&ctx).await;
    }
    if deferred {
        return pause_before_batch(writer, seams, admission)
            .await
            .map(BatchOutcome::Stopped);
    }
    if !dispatching {
        if let Some(changes) = changes {
            changes.tell(writer, seams).await;
        }
        return Ok(match scope_end.zip(finish) {
            Some((reason, finish)) => BatchOutcome::Stopped(
                scope_ended(writer, seams, run_id, finish, &reason, &[]).await,
            ),
            None => BatchOutcome::Closed,
        });
    }
    // The calls that are sent, with their keys: a known call's from its intent, a new call's
    // from the intent just written.
    let sending: Vec<ToolCall> = calls
        .iter()
        .zip(&plans)
        .filter(|(_, plan)| matches!(plan, CallPlan::Dispatch(_)))
        .map(|(call, _)| call.clone())
        .collect();
    let keys: Vec<(ToolCallId, String)> = sending
        .iter()
        .filter_map(|call| {
            let key = match known_of(call) {
                Some(known) => known.key.clone(),
                None => written.iter().find_map(|record| match record {
                    Record::ToolIntent(intent) if intent.tool_call_id == call.tool_call_id => {
                        intent.call_key.clone()
                    }
                    _ => None,
                }),
            };
            key.map(|key| (call.tool_call_id.clone(), key))
        })
        .collect();
    let registrations: Vec<DispatchRegistration> = keys
        .iter()
        .map(|(tool_call_id, call_key)| DispatchRegistration {
            tool_call_id: tool_call_id.clone(),
            call_key: call_key.clone(),
            approved: false,
        })
        .collect();
    let registration_error = if registrations.is_empty() {
        None
    } else {
        seams
            .tools
            .register_dispatch_group(&ctx, &registrations)
            .await
            .err()
            .map(|error| format!("late-results registration: {error}"))
    };

    let held: Vec<Option<&ProviderHeldReply>> = sending
        .iter()
        .map(|call| known_of(call).and_then(|known| known.held.as_ref()))
        .collect();
    let plan = DispatchPlan {
        ctx: &ctx,
        calls: &sending,
        keys: &keys,
        route_facts: &route_facts,
        recorded_targets: &recorded_targets,
        held: &held,
        registration_error: registration_error.as_deref(),
        scope_end,
        guard,
        batch_id: &batch_id,
        run_id,
        sequential,
        hooks,
        saver: output_saver(writer, seams, manifest).await,
        step_id,
        changes,
    };
    // Dispatched calls and runner-owned sleeps share one wait and one warming budget. On resume,
    // count the warms already sent since this batch's model request.
    let spend = warming.map_or(0.0, |warming| warming.spent(writer.operations(), step_id));
    let sent = warming.map_or(0, |_| warm_count(writer.operations(), step_id));
    let (dispatched, sleep_left) = broca_core::keep_warm_wait::wait_tools_with_spend(
        async {
            let dispatched = dispatch_all(writer, seams, &plan).await?;
            let sleep_left = match &dispatched {
                // A sleep starts when the calls before it have their results, and a provider still
                // holds one. The run pauses for that result, which is stored as soon as it
                // comes; the resumed run then sleeps.
                Dispatched::Held(_) => plans
                    .iter()
                    .any(|plan| matches!(plan, CallPlan::Sleep { .. })),
                // The run ends with this batch, so nothing in it sleeps.
                Dispatched::All {
                    scope_end: Some(_), ..
                } => false,
                // A sleep cut short by shutdown stays open for the resumed run to finish.
                Dispatched::All { .. } => {
                    persistent::sleeps(
                        writer,
                        seams,
                        (run_id, &batch_id),
                        calls,
                        &plans,
                        sends_read,
                    )
                    .await?
                }
            };
            Ok::<_, LoopError>((dispatched, sleep_left))
        },
        warming.map(|warming| warming.wait(&seams.cancel, sent)),
        spend,
    )
    .await?;
    // Calls a provider still holds. A synthesized terminal for a repeat of one of their ids
    // waits until the held call's own result is stored: an outcome names only its id, and
    // reading the session back gives it to the first copy still open, which would be the held
    // call.
    let (still_held, closed, scope_end) = match dispatched {
        Dispatched::All { closed, scope_end } => {
            (std::collections::HashSet::new(), closed, scope_end)
        }
        Dispatched::Held(settled) => (
            sending
                .iter()
                .zip(settled)
                .filter(|(_, done)| !done)
                .map(|(call, _)| &call.tool_call_id)
                .collect(),
            Vec::new(),
            None,
        ),
    };
    if let Some(reason) = &scope_end {
        leave_clock_calls(&mut plans, calls, &clock_now, reason, (seams.now_ms)());
    }
    // The answers, back in the message's order, with each synthesized terminal in its place.
    let mut records = Vec::new();
    // A repeat of a clock call's id waits while clock calls are unanswered, because a shutdown cut
    // a sleep short or a provider's hold kept one from starting: an outcome names only its id, and
    // reading the session back would give the repeat's error to the first copy still open.
    let clock_ids: std::collections::HashSet<&ToolCallId> = calls
        .iter()
        .zip(&plans)
        .filter(|(_, plan)| {
            sleep_left && matches!(plan, CallPlan::Sleep { .. } | CallPlan::Clock { .. })
        })
        .map(|(call, _)| &call.tool_call_id)
        .collect();
    for plan in &plans {
        match plan {
            // Its answer was appended when it arrived.
            CallPlan::Dispatch(_) => {}
            CallPlan::Synthetic { result, .. }
                if still_held.contains(&result.tool_call_id)
                    || clock_ids.contains(&result.tool_call_id) => {}
            CallPlan::Synthetic { result, reason } => terminal_with_reason(
                &mut records,
                run_id,
                &batch_id,
                result.clone(),
                CallOutcome::Completed,
                reason.clone(),
                Some((seams.now_ms)()),
            ),
            CallPlan::NoDispatch(..)
            | CallPlan::HookTerminal { .. }
            | CallPlan::Sleep { .. }
            | CallPlan::Clock { .. } => {}
        }
    }
    if !still_held.is_empty() || sleep_left {
        // The answers that came in are durable before the run pauses; the batch stays open.
        if !records.is_empty() {
            writer.append(&records, true).await?;
        }
        let (reason, held_ctx) = if still_held.is_empty() {
            // Only the sleep is left: the plane's calls are done, and the run pauses for the
            // restart, whose resume sleeps what is left.
            let _ = seams.tools.batch_finished(&ctx).await;
            (PauseReason::Restart, None)
        } else {
            (PauseReason::ToolHeld, Some(&ctx))
        };
        let finished = pause(writer, seams, run_id, reason, None, None, held_ctx).await?;
        return Ok(BatchOutcome::Held(finished));
    }
    // A batch that closed held calls isn't finished on the plane: the provider still holds them
    // until it's asked to withdraw them.
    if closed.is_empty() {
        let _ = seams.tools.batch_finished(&ctx).await;
    }
    records.push(Record::BatchEnd(BatchEnd {
        run_id: run_id.into(),
        batch_id,
    }));
    // Budget firings caused by the step's calls go in the barrier that closes its batch; a batch
    // that closes held calls on a cancel makes none. Queued sends ride on its results in the same
    // barrier, after its end, read as it closes.
    let ordered = Box::pin(ordered_sends(writer, sends_read)).await?;
    let closed_at = (seams.now_ms)();
    // The same write ends a run whose scope is gone.
    let ended = match &scope_end {
        Some(_) => Some(scope_ended_record(writer, seams, run_id)?),
        None => None,
    };
    let (finish, mut end) = ended.unzip();
    let mut records = Some(records);
    let cancelling = !closed.is_empty();
    writer
        .append_with(
            &mut |conversation, operations, first_seq| {
                let mut batch = records.take().expect("one batch");
                let rides = tool_batch_deliveries(
                    conversation,
                    operations,
                    &batch,
                    &ordered,
                    run_id,
                    contract,
                    system_after,
                    closed_at,
                );
                batch.extend(rides);
                if !cancelling {
                    let placing = closing_places(conversation);
                    let firings = crate::budget::due(
                        conversation,
                        operations,
                        first_seq,
                        batch.len(),
                        placing,
                    );
                    batch.extend(firings);
                }
                if let Some(end) = end.take() {
                    batch.extend(placed_copies(operations, run_id));
                    batch.push(end);
                }
                batch
            },
            true,
        )
        .await?;
    if let Some(changes) = changes {
        changes.tell(writer, seams).await;
    }
    if let Some((reason, finish)) = scope_end.zip(finish) {
        let finished = scope_ended(writer, seams, run_id, finish, &reason, &closed).await;
        return Ok(BatchOutcome::Stopped(finished));
    }
    if !closed.is_empty() {
        return Ok(BatchOutcome::Cancelled(closed));
    }
    Ok(BatchOutcome::Closed)
}

/// A call that was never sent: its no-dispatch result in the transcript and its reason in
/// the ledger.
fn no_dispatch(
    records: &mut Vec<Record>,
    run_id: &str,
    batch_id: &str,
    id: &ToolCallId,
    reason: &NoDispatchReason,
    hooks: Option<Value>,
    now: u64,
) {
    let result = broca_core::tool_results::no_dispatch_result(id, reason);
    let digest = dispatch_records::result_digest(&result);
    let is_error = result.is_error;
    records.push(Record::ToolReply(ToolReply {
        run_id: run_id.into(),
        batch_id: Some(batch_id.into()),
        result,
        finished_at_ms: Some(now),
        tags_v1: None,
        media: Vec::new(),
    }));
    records.push(Record::ToolOutcome(ToolOutcome {
        yielded_by: None,
        display_fact: None,
        activity_watermark_ms: None,
        unsent_intent_key: None,
        run_id: run_id.into(),
        batch_id: batch_id.into(),
        tool_call_id: id.clone(),
        outcome: CallOutcome::NotDispatched,
        result_digest: digest,
        is_error,
        reason: None,
        finished_at_ms: Some(now),
        detail: (serde_json::to_value(reason).ok()).map(Into::into),
        hooks: hooks.map(Into::into),
        // Minted by the entry-facts writer, which knows the seq this record takes.
        call_key: None,
    }));
}

/// A call a pre-tool hook refused: its result in the transcript and its outcome, completed with
/// the refusal's reason code, in the ledger.
fn hook_terminal(
    records: &mut Vec<Record>,
    run_id: &str,
    batch_id: &str,
    result: ToolResult,
    reason: String,
    hooks: Option<Value>,
    now: u64,
) {
    terminal_with_reason(
        records,
        run_id,
        batch_id,
        result,
        CallOutcome::Completed,
        Some(reason),
        Some(now),
    );
    if let Some(Record::ToolOutcome(outcome)) = records.last_mut() {
        outcome.hooks = (hooks).map(Into::into);
    }
}

/// A stop condition held on a step that asked for tools. The calls are never dispatched: each
/// gets a result saying so, and the batch and the run's end are durable together, so a crash
/// either loses both (the resumed run takes the step again) or keeps both (the run is over).
/// The structured output a run froze, read from its frozen render config.
fn structured_of(
    admission: &Admission,
) -> Option<broca_protocol::structured_output::FrozenStructuredOutput> {
    broca_protocol::structured_output::FrozenStructuredOutput::from_frozen_render_config(Some(
        &admission.render_config,
    ))
}

/// The step's request for the model it goes to, the run's own or the refusal-fallback model,
/// with its output cap (see `output::reserve`).
fn reserve_for<W: Writer>(
    writer: &W,
    step_id: u64,
    mut opts: CallOptions,
    fallback: Option<ModelHandle>,
) -> CallOptions {
    if let Some(fallback) = fallback {
        opts.target_model = Some(fallback);
    }
    crate::output::reserve(writer.operations(), step_id, opts)
}

/// The cache lifetime the run's requests ask the provider for, when they ask for one it honours, is
/// read from the run's frozen render config. Only this lifetime can prove the cache expired.
pub(crate) fn requested_cache_ttl(admission: &Admission) -> Option<u64> {
    let frozen: broca_provider::wire::FrozenRenderConfig =
        serde_json::from_value(Value::clone(&admission.render_config)).ok()?;
    broca_provider::cache_warm::requested_ttl_ms(&admission.model.provider_module_id, &frozen)
}

/// A structured-output result record for run `run_id`.
fn structured_result(
    run_id: &str,
    result: broca_protocol::structured_output::StructuredOutputResult,
) -> Record {
    Record::StructuredResult(broca_session_store::record::StructuredResult {
        run_id: run_id.into(),
        result: serde_json::to_value(result).expect("a structured result encodes"),
    })
}

/// Whether the run's route would take a turn-scoped system message right after a tool batch's
/// results; queried from the provider before a batch commits.
fn system_after_results<P: Provider>(provider: &P) -> bool {
    provider.turn_system_possible(Some(&Message::new(Role::Tool, Vec::new())), false)
}

/// The result a call gets when the run stopped before the call was dispatched.
const NOT_DISPATCHED: &str =
    "tool not run: the run was interrupted before this call was dispatched";

/// Asks each held call's provider to withdraw it, once the run's end is durable. Best effort:
/// a failure can't reopen the call, and a late answer for it is already ignored.
async fn withdraw<P, T>(seams: &Seams<'_, P, T>, closed: &[ProviderHeldReply]) {
    if let Some(lifecycle) = seams.held {
        for reply in closed {
            let _ = lifecycle.withdraw_held(reply).await;
        }
    }
}

/// A completed result keeps only the media the batch's capture holds for that exact call; every
/// other media part becomes a provenance marker before hooks or the record see the result. A
/// reference to stored bytes, or one with the right digest and other metadata, isn't evidence
/// that this call produced them.
fn checked(ctx: &BatchCtx, mut answer: DispatchResult) -> DispatchResult {
    if let DispatchResult::Completed(result) | DispatchResult::Yielded { result, .. } = &mut answer
    {
        checked_result(ctx, result);
    }
    answer
}

fn checked_result(ctx: &BatchCtx, result: &mut UncutResult) {
    let captured = ctx
        .media_capture
        .as_ref()
        .map(|capture| capture.captured_for(&ctx.batch_id, result.tool_call_id()))
        .unwrap_or_default();
    result.enforce_provenance(&captured);
}

/// What a boundary batch decided: the run's end, a pause or the step's start. The writer adds facts
/// after it: those of the messages the batch placed, and those of a turn whose calls the end closed.
fn decision(records: &[Record]) -> Option<&Record> {
    let decides = |record: &&Record| {
        matches!(
            record,
            Record::RunEnd(_) | Record::Pause(_) | Record::StepStart(_)
        )
    };
    records.iter().rev().find(decides)
}

pub(crate) fn run_state<W: Writer>(writer: &W) -> &broca_session_store::fold::operations::Run {
    writer
        .operations()
        .run
        .as_ref()
        .expect("the run's start is appended before any step")
}

/// Copies of the messages steered or delivered since the last boundary, as transcript
/// entries. Each names the seq of the record that accepted it.
fn placed_copies(operations: &Operations, run_id: &str) -> Vec<Record> {
    let Some(run) = operations.run.as_ref() else {
        return Vec::new();
    };
    run.pending_steers
        .iter()
        .flat_map(|pending| {
            pending
                .messages
                .iter()
                .enumerate()
                .map(move |(index, message)| {
                    Record::Input(Input {
                        // The copy's media are stored where the accepting record stored them.
                        media: pending.media_at(index),
                        run_id: run_id.to_string(),
                        placement: pending.placement,
                        message: Arc::new(message.clone()),
                        written_at_ms: pending.written_at_ms,
                        submission_id: pending.submission_id.clone(),
                        notice: None,
                        tags_v1: pending.tags_at(index),
                        receipt_seq: pending.seq,
                        pruned: Vec::new(),
                    })
                })
        })
        .collect()
}

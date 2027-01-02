//! The run-executor seam.
//!
//! The coordinator actor does not call `run_loop` directly — it depends on this
//! [`RunExecutor`] trait. That keeps the actor's concurrency (registry, state machine,
//! close teardown, races) PURE and deterministically testable: the race harness drives a
//! CONTROLLABLE fake executor (signal exactly when a run finishes, hold a run open while a
//! close/subscribe races), which a real LLM loop could never do reproducibly. The real
//! adapter runs each store job through `broca_session_loop` (see [`StoreRunJob`]) and is the
//! only place that touches the loop.

use std::sync::Arc;

use async_trait::async_trait;
use broca_core::{OutputEvent, RunControl, RunError, RunRequest};
use broca_protocol::BindIdentity;
use cortexkit_role_llm_runner::head_selection::{PlanModel, PlanModelProblem};
use tokio::sync::mpsc;

#[path = "executor_fork.rs"]
mod fork;
pub use fork::fork_admission_id;
pub(crate) use fork::fork_conversation_key;
pub use fork::{
    ForkCallJob, ForkCallOutcome, ForkCallRefusal, ForkMedia, ForkReleaseJob, ForkStepSpend,
};

#[derive(Debug)]
pub enum CreatingPlanSelectionError {
    Invalid(PlanModelProblem),
    CredentialsUnavailable,
}

pub type CreatingPlanSelection = Result<Option<PlanModel>, CreatingPlanSelectionError>;

/// Why a question about the model that a chat goes on with has no answer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ModelFactsError {
    /// This runner has no such model, or no facts of it that a chat could go on with.
    NoSuchModel(String),
    /// What the answer is read from isn't there yet, such as the vault's credential listing just
    /// after a start. The same question may be answered a moment later.
    NotYet(String),
}

impl std::fmt::Display for ModelFactsError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let (Self::NoSuchModel(message) | Self::NotYet(message)) = self;
        f.write_str(message)
    }
}

/// Which start mode a run uses (the coordinator decides; the executor obeys).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RunKind {
    /// A fresh run, or resume the last (unfinished) run of an existing session — the executor
    /// distinguishes these from the session's records (none ⇒ fresh, some ⇒ resume).
    FreshOrResume,
    /// Append a NEW run to an IDLE session (the prior conversation is the prefix). Only valid
    /// over a session whose runs have finished.
    AppendEpisode,
    /// Continue a run that paused awaiting re-auth (after the credential refreshed).
    ResumeAfterAuth,
}

/// Decides whether a new send, or a queued one whose turn has come, may be admitted under the
/// model list this process holds now.
#[async_trait]
pub trait SendListCheck: Send + Sync {
    /// How much longer the last check permits the list. `None` when it has to be checked again.
    fn permitted_for(&self) -> Option<std::time::Duration>;

    /// The trust id of the list this process holds, `None` when it has none.
    fn list_id(&self) -> Option<String>;

    /// Reads the list again first when it may not be used as it is. Refuses with
    /// [`RunError::CatalogWithdrawn`], or with [`RunError::Transient`] where a missing list is
    /// refused, and answers within `left` either way. With no time left, the answer is what is
    /// known now.
    async fn may_admit(&self, left: std::time::Duration) -> Result<(), RunError>;

    /// Whether a send that was decided under the list `id` may go on with it. When the last check
    /// has run out, this checks again instead of saying no, and never waits for a new list: the
    /// work on a message of a long chat takes longer than one check counts.
    async fn still_permits(&self, id: Option<&str>) -> bool {
        // The id is read last: a list installed in between is then not taken for the one that
        // was permitted.
        self.permitted_for().is_some() && self.list_id().as_deref() == id
    }
}

/// A checked saved Routing request, with the scope under which the first ask went out.
pub struct WaitingAdmission {
    pub saved: broca_session_store::record::ValidatedRoutingAdmission,
    pub started_scope: Option<broca_protocol::SessionScope>,
    pub scope: Option<broca_protocol::SessionScope>,
    pub baseline: broca_protocol::SpendLimitReached,
}

pub enum AdmissionRepeat {
    Unanswered,
    SameLimit,
    Changed,
    Granted,
    Declined(Vec<u8>),
}

/// A pending card is unchanged by activity elsewhere on the limit. Without a card, compare
/// the same public detail the pause records, not transient counters or diagnostic causes.
pub fn same_waiting_limit(
    previous: &broca_protocol::SpendLimitReached,
    next: &broca_protocol::SpendLimitReached,
) -> bool {
    previous.card_id == next.card_id
        && (previous.card_id.is_some()
            || broca_protocol::stored_spend_limit_detail(previous.clone())
                == broca_protocol::stored_spend_limit_detail(next.clone()))
}

/// Drives ONE agentic run to a terminal under an already-held lease, emitting its
/// OutputStream to `out`. Neither acquires nor releases a lease (the actor owns the lease
/// for the whole session lifetime). Implementors: the real loop adapter, and the test
/// fake.
#[async_trait]
pub trait RunExecutor: Send + Sync + 'static {
    fn model_cost_target(
        &self,
        _model: &mut PlanModel,
        _tier_override: Option<cortexkit_role_llm_runner::service_tier::ServiceTier>,
    ) -> crate::model_change::ModelCostTarget {
        crate::model_change::ModelCostTarget::default()
    }
    /// Whether this executor can safely admit a queued send that opted in to wait for an account.
    fn admits_replay_aware_sends(&self) -> bool {
        false
    }

    fn spend_budget(&self) -> Option<Arc<dyn broca_session_loop::spend_limit::BudgetOwner>> {
        None
    }

    async fn repeat_waiting_admission(
        &self,
        _session: &broca_protocol::BindIdentity,
        _question: &WaitingAdmission,
        _stop: &tokio_util::sync::CancellationToken,
    ) -> AdmissionRepeat {
        AdmissionRepeat::Unanswered
    }

    /// Local durable spending-card delivery, when installed by the executor.
    fn spending_cards(&self) -> Option<Arc<crate::spend_card::delivery::Controller>> {
        None
    }
    /// Ask the service that filed a spending-limit card to withdraw it after the run ends.
    async fn withdraw_spend_limit(&self, _pause: &broca_session_store::record::SpendLimitPause) {}

    /// Normalize an explicit joining temperature only for compatibility comparison. The outer
    /// `None` means model facts are unavailable and the actor must compare the value literally;
    /// `Some(None)` means this model omits temperature. This never changes the running request.
    /// `model` names the provider whose rows the catalog lists it in, also where the run
    /// borrowed them.
    fn joining_temperature(
        &self,
        _model: &broca_protocol::request::ModelHandle,
        _frozen_render_config: &serde_json::Value,
        _requested: f64,
    ) -> Option<Option<f64>> {
        None
    }

    /// Resolve a selectable model without admitting a run or changing routing state.
    fn head_selection_wire(
        &self,
        _model: &cortexkit_role_llm_runner::head_selection::PlanModel,
    ) -> Option<String> {
        None
    }

    /// Asked before a new send, or a queued one whose turn has come, reads anything from the model
    /// list. `None` admits sends without asking.
    fn send_list_check(&self) -> Option<Arc<dyn SendListCheck>> {
        None
    }

    /// Check a creating send's selection, distinguishing unavailable credentials from invalid input.
    async fn check_creating_plan_selection(
        &self,
        plan: &serde_json::Value,
    ) -> CreatingPlanSelection {
        self.check_plan_selection(plan)
            .await
            .map_err(CreatingPlanSelectionError::Invalid)
    }

    async fn check_plan_selection(
        &self,
        plan: &serde_json::Value,
    ) -> Result<
        Option<cortexkit_role_llm_runner::head_selection::PlanModel>,
        cortexkit_role_llm_runner::head_selection::PlanModelProblem,
    > {
        cortexkit_role_llm_runner::head_selection::check_plan(
            plan,
            &broca_wire::broca_role_describe(env!("CARGO_PKG_VERSION")).role,
            |model| self.head_selection_wire(model),
        )
    }

    /// The context limit a fresh run of `model` would freeze, resolved as the run resolves it
    /// but without choosing an account, reading a credential or touching a connection: what a
    /// plan refresh that adds a compaction provider is checked against, since a run on the
    /// compaction contract can't run without one. A send may name its own `context_limit`, which
    /// a run prefers, but a refresh carries none and a later send may not, so only the resolved
    /// limit counts here. `Ok(None)` when resolution gives none (an opaque endpoint); `Err` when
    /// it couldn't run, with its cause. A runner that can't resolve models answers `Err`.
    async fn compaction_context_limit(
        &self,
        _model: &cortexkit_role_llm_runner::head_selection::PlanModel,
    ) -> Result<Option<u64>, String> {
        Err("this runner can't resolve a model's context limit".into())
    }

    /// The module id this runner is known by to the modules it hands a chat to.
    fn runner_module(&self) -> &str {
        "broca"
    }

    /// Resolve the model facts that compaction Setup would send for a fresh default run,
    /// without admitting one or selecting a provider account.
    async fn move_setup(
        &self,
        _request: &broca_wire::head_import::SealMoveList,
    ) -> Result<crate::store_import::MoveSetup, ModelFactsError> {
        Err(ModelFactsError::NoSuchModel(
            "this runner can't resolve compaction Setup for a harness move".into(),
        ))
    }

    /// How a request for `model` sends its provider's signatures back, or `None` when none can
    /// be.
    async fn signature_form(
        &self,
        _model: &broca_protocol::ModelHandle,
    ) -> Result<Option<broca_neutral::SignatureForm>, ModelFactsError> {
        Ok(None)
    }

    /// Validate the abstract level before a send can enter the durable queue.
    fn check_service_tier(
        &self,
        _request: &broca_protocol::request::SubmissionRequest,
    ) -> Result<(), String> {
        Ok(())
    }
    /// Validate the effective sign-in method before a routed send can be durably queued.
    fn check_account_route(
        &self,
        _request: &broca_protocol::request::SubmissionRequest,
    ) -> Result<(), String> {
        Ok(())
    }
    /// The email on a cached vault row, never a vault request on a read path.
    fn cached_account_email(
        &self,
        _selection: &broca_records::record::AuthSelection,
    ) -> Option<String> {
        None
    }
    /// Whether current settings or cached sign-in facts rule out a refusal round. Read paths
    /// never ask routing or refresh the vault to make this comparison.
    fn fallback_round_ended(
        &self,
        _provider: &str,
        _account: Option<&str>,
        _resolved_credential: Option<&str>,
        _live: bool,
    ) -> bool {
        false
    }
    /// Quote current catalog media facts for enqueue and read-only fresh-send preflight.
    /// Actual admission checks again against the provider's frozen render config.
    async fn media_profile(
        &self,
        _request: &broca_protocol::request::SubmissionRequest,
    ) -> Result<Option<Box<broca_provider::media_profile::MediaProfile>>, RunError> {
        Ok(None)
    }
    /// Where a provider-held call waits for its late result (see `crate::held_slots`). Without
    /// it a run that resumes on a held call stays paused, because nothing can deliver to it.
    fn provider_held_lifecycle(
        &self,
    ) -> Option<Arc<dyn broca_core::tool_plane::ProviderHeldLifecycle>> {
        None
    }

    /// The adapter that calls the compaction provider's Setup. Its presence enables
    /// compaction writes; the actor supplies it through `RunControl`.
    fn compaction_plane(&self) -> Option<Arc<dyn broca_core::CompactionPlane>> {
        None
    }

    fn compaction_views(&self) -> Option<Arc<dyn broca_core::CompactionViews>> {
        None
    }

    /// The same session-scoped hook adapter used by the run loop. Input hooks execute in
    /// the actor before a send writes or interrupts anything, never under the steer lock.
    fn hook_plane(&self) -> Option<Arc<dyn broca_core::HookPlane>> {
        None
    }

    /// Where the whole text of `bind`'s cut results goes, as the run loop's tool plane says
    /// (`ToolPlane::output_saver`), for a result that no running batch takes.
    async fn output_saver(
        &self,
        _bind: &broca_protocol::BindIdentity,
        _manifest: &broca_core::capability::ToolManifest,
    ) -> Option<broca_core::saved_output::OutputSaver> {
        None
    }

    /// Answers whether this computer has a network at all. `None` is taken as "it has one".
    fn network_check(&self) -> Option<Arc<dyn broca_core::network::NetworkCheck>> {
        None
    }

    /// Runs one run of a session. An executor that runs no sessions (a test's) refuses with
    /// nothing written.
    async fn execute_on_store(
        &self,
        job: StoreRunJob,
        _out: mpsc::Sender<OutputEvent>,
    ) -> StoreRunEnd {
        StoreRunEnd {
            parts: job.parts,
            result: Err(StoreRunError::Admission(RunError::Config(
                "this executor runs no sessions".into(),
            ))),
        }
    }

    /// Called by the actor's CLOSE teardown when a session ends (the lineage idles to
    /// close), so an executor holding per-session resources keyed off a SHARED handle can
    /// release them. The real executor uses it to send a route GOODBYE for the session so a
    /// shared subc consumer connection doesn't accumulate stale route channels across
    /// sessions. Default no-op (the in-process fakes hold nothing per session). Best-effort:
    /// a failure here must not block the close.
    async fn on_session_close(&self, _session: &BindIdentity) {}

    /// Retention may delete a session with no actor to run the async close hook. Retire its
    /// cached routes before returning so a later generation cannot inherit their teardown.
    fn on_session_deleted(&self, _session: &BindIdentity) {}

    /// Discard authenticated connection state when a session is deleted or moved.
    fn retire_session_transport(&self, _session: &BindIdentity) {}

    /// Drop only idle connections while a move probes whether a session is busy.
    fn retire_idle_session_transport(&self, _session: &BindIdentity) {}

    /// Discard idle and borrowed connections after the module's shutdown grace period.
    fn retire_all_transports(&self) {}

    /// Best-effort transport diagnostics after the store's runs have stopped.
    async fn save_cache_evidence(&self, _deadline: tokio::time::Instant) {}

    /// Quote the next cache-refresh request and one uncached request from the in-memory model
    /// catalog, current at decision time. The frozen provider/model selects the rate row;
    /// the frozen account method selects subscription or metered pricing. Missing rates refuse
    /// warming.
    fn warm_costs(
        &self,
        _config: &broca_records::record::RunConfig,
        _prefix_tokens: u64,
        _ttl_ms: u64,
    ) -> Result<broca_core::keep_warm::WarmCosts, String> {
        Err("pricing_unavailable".into())
    }

    /// Price the returned Responses usage in the same units as `warm_costs`.
    /// Drivers without usage pricing retain the pre-send estimate.
    fn responses_warm_cost(
        &self,
        _config: &broca_records::record::RunConfig,
        _usage: broca_protocol::Usage,
    ) -> Result<f64, String> {
        Err("pricing_unavailable".into())
    }

    /// A failed warm consumes only provider-reported usage, not a cache-refresh estimate.
    fn failed_warm_cost(
        &self,
        _config: &broca_records::record::RunConfig,
        _reservation: &broca_records::record::AttemptReservation,
        _envelope: &broca_records::record::AttemptEnvelope,
        _ttl_ms: Option<u64>,
    ) -> Result<f64, String> {
        Err("reported warm usage pricing unavailable".into())
    }

    /// Check quota before an automatic cache-refresh request. An error prevents the send;
    /// the tool-wait keep-warm scheduler logs the returned error code once and stops warming
    /// for the rest of this tool wait.
    async fn warm_quota(
        &self,
        _config: &broca_records::record::RunConfig,
        _headers: &std::collections::BTreeMap<String, String>,
    ) -> Result<(), String> {
        Ok(())
    }

    /// Override expiry-based timing with an interval after the last request was sent,
    /// for providers that do not document whether a cached read extends retention.
    fn warm_after_send_ms(&self, _config: &broca_records::record::RunConfig) -> Option<u64> {
        None
    }

    /// Build the provider from the recorded run config and a freshly read credential, then
    /// re-send the last model request with output suppressed. Requests rebuilt from the
    /// session's records must match their recorded body digest before sending.
    /// Provider errors after sending mean a request may have been sent; other errors mean
    /// none was sent. The default executor cannot warm.
    async fn warm(&self, _job: WarmJob) -> WarmResult {
        Err(WarmError::Unsupported(
            "this runner cannot warm a prompt cache".into(),
        ))
    }

    /// Make one attempt of a fork's ask (llm-runner `fork_answer`): admit it with routing when
    /// the head's account is routed, check the account, render and check the base, send the
    /// fork's request once, refuse any tool call, and release the admission, as the fields of
    /// [`ForkCallJob`] and the variants of [`ForkCallOutcome`] describe. Never writes the head's
    /// session, takes its lease or waits on its run. The default executor serves no fork.
    async fn fork_call(&self, _job: ForkCallJob) -> ForkCallOutcome {
        ForkCallOutcome::Refused(ForkCallRefusal::Unsupported(
            "this runner cannot answer fork questions".into(),
        ))
    }

    /// Release a fork attempt's routing admission that no [`RunExecutor::fork_call`] released:
    /// one whose attempt was in flight when the module stopped. Sends `route.account_observe`
    /// `run_finished` for it when the head's account is routed; does nothing otherwise. `Err`
    /// means the release may not have reached routing, and the fork manager asks again the
    /// next time it opens the fork.
    async fn fork_release(&self, _job: ForkReleaseJob) -> Result<(), String> {
        Ok(())
    }

    /// Give back an unstarted model admission. `false` leaves the saved question
    /// available for the next open to retry; an unsupported operation is final.
    async fn release_model_admission(&self, _admission_id: &str) -> bool {
        true
    }

    /// Recover and return an unused hold that the saved question may have placed.
    async fn release_unanswered_model_admission(
        &self,
        _session: &BindIdentity,
        question: broca_session_store::record::ValidatedAccountQuestion,
    ) -> bool {
        self.release_model_admission(&question.admission.params.admission_id)
            .await
    }

    /// Whether the routing admission of the fork attempt `admission_id`, whose
    /// [`RunExecutor::fork_call`] just returned, may not have been released because routing
    /// couldn't be told. The fork manager then records no release, so it asks again with
    /// [`RunExecutor::fork_release`] the next time it opens the fork. Asking takes the answer.
    fn fork_release_failed(&self, _admission_id: &str) -> bool {
        false
    }
}

/// One run of a session, as the store actor hands it to the executor. The actor builds the
/// request and the session's part of the run control; the executor resolves the credential, routing, provider and the model's entry in the model catalog,
/// completes the control, admits the run by `broca_session_loop::admit::admission` and runs it
/// through `writer`.
pub struct StoreRunJob {
    /// A metered run's in-memory budget state, shared across pauses and resume jobs.
    pub spend_budget: Option<Arc<broca_session_loop::spend_limit::RunBudget>>,
    pub req: RunRequest,
    /// Caller-scoped credential selection carried separately from core's provider-agnostic
    /// request. The executor resolves it at admission and freezes only the resulting credential.
    pub auth: Option<broca_protocol::AuthRequest>,
    pub control: RunControl,
    /// The run's writer: a client of the store actor, which owns the session.
    pub writer: broca_session_loop::shared::ActorWriter,
    /// Where the run's setup parts are stored and read back, lent by the actor for the run and
    /// handed back in [`StoreRunEnd`].
    pub parts: Box<dyn broca_session_loop::parts::Parts>,
    pub mode: StoreRunMode,
    /// What the run renders media from (see `store_media`), sent once the session's image index is
    /// ready. `None` for a seal, which calls no model.
    pub media: Option<crate::store_media::StoreRunMediaWait>,
    /// The abstract service tier level the send admitted: routing may choose another, and a fresh
    /// run's admission applies it to the request it freezes.
    pub queued_service_tier: Option<String>,
    /// For a new send's own run: the wait for its model list, which is checked once more right
    /// before the run's start is written. When the list may not be used then, the run is refused
    /// after [`crate::SendListWait::decide_again`], and the actor has the send decided again.
    pub list_wait: Option<crate::SendListWait>,
    /// What warms the prompt cache while the run waits on tool calls, for a run whose keep-warm
    /// is `auto` (`broca_session_loop::run::Seams::keep_warm`). `None` warms nothing.
    pub keep_warm: Option<
        Arc<dyn broca_core::keep_warm_wait::KeepWarmDriver<broca_session_loop::run::Admission>>,
    >,
}

/// What a store run does: admit a new run, or carry on or end the session's unfinished one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StoreRunMode {
    /// Admit the job's request as a new run.
    Fresh,
    /// Continue the session's unfinished run from its last durable boundary.
    Resume,
    /// Re-check a sign-in pause, allowing one fresh account-continuation question.
    RecheckSignIn,
    /// Look at the sign-in of a paused run that nobody sent again, and ask routing for another
    /// account if it still doesn't work. A look that fails leaves the run paused.
    ProbeSignIn {
        /// Whether the run goes on when its own sign-in works again.
        goes_on: bool,
    },
    /// Ask again at a durable spend-limit pause before writing a resume.
    RecheckSpendLimit,
    /// End the session's unfinished run `Interrupted` without calling the model:
    /// `broca_session_loop::seal`.
    Seal(broca_core::seal::SealCause),
}

/// How a store run ended, with the parts store its job lent.
pub struct StoreRunEnd {
    pub parts: Box<dyn broca_session_loop::parts::Parts>,
    pub result: Result<broca_session_loop::run::Finished, StoreRunError>,
}

/// Why a store run ended without a finish the loop recorded.
#[derive(Debug)]
pub enum StoreRunError {
    /// Resolving or admitting the run failed before anything was written.
    Admission(RunError),
    /// The loop stopped; see [`broca_session_loop::run::LoopError`].
    Loop(broca_session_loop::run::LoopError),
}

/// Send one warm of `base` through `provider`, which holds the session's frozen config and a
/// freshly read credential. An executor's [`RunExecutor::warm`] ends here.
///
/// A recorded base is rendered by `provider` and sent only when those bytes have exactly the
/// digest its step recorded: any difference would warm a different prefix, so nothing is sent.
pub async fn send_warm(
    provider: &dyn broca_core::Provider,
    base: WarmBase,
) -> Result<broca_core::WarmSent, WarmError> {
    let bytes = prepare_warm_base(provider, base).await?;
    provider.warm(bytes.as_slice()).await.map_err(warm_failure)
}

/// Render and check the warm prefix before granting the transport a billing hook.
pub async fn send_warm_with_hook(
    provider: &dyn broca_core::Provider,
    base: WarmBase,
    hook: Option<Arc<dyn broca_core::run::AttemptHook>>,
) -> Result<broca_core::WarmSent, WarmError> {
    let bytes = prepare_warm_base(provider, base).await?;
    let result = match hook {
        Some(hook) => provider.warm_with_hook(bytes.as_slice(), Some(hook)).await,
        None => provider.warm(bytes.as_slice()).await,
    };
    result.map_err(warm_failure)
}

enum WarmBody {
    InFlight(Arc<dyn AsRef<[u8]> + Send + Sync>),
    Rebuilt(Vec<u8>),
}

impl WarmBody {
    fn as_slice(&self) -> &[u8] {
        match self {
            Self::InFlight(body) => body.as_ref().as_ref(),
            Self::Rebuilt(body) => body,
        }
    }
}

async fn prepare_warm_base(
    provider: &dyn broca_core::Provider,
    base: WarmBase,
) -> Result<WarmBody, WarmError> {
    let base = match base {
        WarmBase::RecordedMedia { request, renderer } => {
            use broca_session_loop::run::ModelCallReady as _;
            renderer
                .ready()
                .await
                .map_err(|error| WarmError::PrefixUnavailable(error.message))?;
            provider.set_media_request_renderer(renderer.renderer());
            WarmBase::Recorded(request)
        }
        base => base,
    };
    let bytes = match base {
        WarmBase::InFlight(sent) => {
            // The in-flight bytes are already the ones the transport sent, for whichever model
            // it sent them to; the warm must be shaped and addressed for that same model, so
            // the provider follows the route the transport recorded with them. Without this a
            // run on its refusal-fallback model would have its warm addressed as the episode's
            // own model.
            provider.set_step_route(sent.route);
            WarmBody::InFlight(sent.body)
        }
        WarmBase::Recorded(recorded) => {
            // A step the refusal-fallback model answered was rendered and sent for that model,
            // so the warm must render it, and address the warm, the same way: on the source
            // route its bytes would never match the recorded digest. The route is set for a
            // source step too, so a provider reused after a fallback warm goes back to the
            // episode's own model.
            provider.set_step_route(if recorded.route.is_some() {
                broca_core::refusal_fallback::StepRoute::Fallback
            } else {
                broca_core::refusal_fallback::StepRoute::Source
            });
            let rendered = provider
                .try_render_request(&recorded.opts)
                .map_err(|error| WarmError::PrefixUnavailable(error.message))?;
            let digest = broca_core::render::request_digest_hex(&rendered);
            if digest != recorded.request_body_sha256 {
                return Err(WarmError::PrefixUnavailable(format!(
                    "the request rebuilt from the session's log renders to {digest}, not the {} its step \
                     sent",
                    recorded.request_body_sha256
                )));
            }
            WarmBody::Rebuilt(rendered)
        }
        WarmBase::RecordedMedia { .. } => unreachable!("media readiness was resolved above"),
    };
    Ok(bytes)
}

fn warm_failure(failure: broca_core::WarmFailure) -> WarmError {
    match failure {
        broca_core::WarmFailure::Unsupported(reason) => WarmError::Unsupported(reason),
        broca_core::WarmFailure::AccountChanged { frozen, served } => {
            WarmError::AccountChanged { frozen, served }
        }
        broca_core::WarmFailure::Provider(error) => WarmError::Provider(error),
        broca_core::WarmFailure::Withheld(error) => WarmError::Withheld(error),
    }
}

#[cfg(test)]
mod warm_tests {
    use super::*;
    use broca_core::refusal_fallback::StepRoute;
    use broca_core::{Provider, SentRequest, WarmFailure, WarmSent};
    use broca_protocol::{request::CallOptions, NormalizedEvent, StepId};

    struct WarmProbe(Arc<Vec<u8>>);

    #[async_trait]
    impl Provider for WarmProbe {
        async fn step(&self, _: StepId, _: &CallOptions) -> mpsc::Receiver<NormalizedEvent> {
            unreachable!("warming does not start a model step")
        }

        fn set_step_route(&self, route: StepRoute) {
            assert_eq!(route, StepRoute::Fallback);
        }

        async fn warm(&self, body: &[u8]) -> Result<WarmSent, WarmFailure> {
            assert_eq!(body, self.0.as_slice());
            assert_eq!(body.as_ptr(), self.0.as_ptr());
            Err(WarmFailure::Unsupported(
                "probe stops before sending".into(),
            ))
        }
    }

    #[tokio::test]
    async fn warming_borrows_the_transport_body() {
        let body = Arc::new(b"the exact body the transport sent".to_vec());
        let base = SentRequest {
            step_id: StepId(2),
            sha256: broca_core::render::request_digest_hex(&body),
            body: body.clone(),
            sent_at_ms: 0,
            route: StepRoute::Fallback,
            facts: None,
        };
        let probe = WarmProbe(body);
        assert!(matches!(
            send_warm(&probe, WarmBase::InFlight(base.clone())).await,
            Err(WarmError::Unsupported(reason)) if reason == "probe stops before sending"
        ));
        assert!(matches!(
            send_warm_with_hook(&probe, WarmBase::InFlight(base), None).await,
            Err(WarmError::Unsupported(reason)) if reason == "probe stops before sending"
        ));
    }
}

/// The request a cache warm re-sends.
pub enum WarmBase {
    /// The exact bytes the running run's transport sent for its most recent request.
    InFlight(broca_core::SentRequest),
    /// The most recent request the log records, to be rendered again and checked against the
    /// digest its step recorded.
    Recorded(Box<broca_core::RecordedRequest>),
    /// A recorded store request whose media bytes and rendering state must be ready first.
    /// It passes through the same digest check as a recorded request without media.
    RecordedMedia {
        request: Box<broca_core::RecordedRequest>,
        renderer: Arc<crate::store_media::LazyRenderer>,
    },
}

impl WarmBase {
    pub fn uses_refusal_fallback(&self) -> bool {
        match self {
            Self::InFlight(sent) => sent.route == broca_core::refusal_fallback::StepRoute::Fallback,
            Self::Recorded(request) | Self::RecordedMedia { request, .. } => {
                request.route.is_some()
            }
        }
    }
    /// The digest of the request this base stands for.
    pub fn request_body_sha256(&self) -> &str {
        match self {
            WarmBase::InFlight(sent) => &sent.sha256,
            WarmBase::Recorded(recorded) => &recorded.request_body_sha256,
            WarmBase::RecordedMedia { request, .. } => &request.request_body_sha256,
        }
    }
}

/// Keep the spending reservation with the answer until the session records the refresh.
pub type WarmResult = Result<
    (
        broca_core::WarmSent,
        Option<broca_session_loop::spend_limit::Reservation>,
    ),
    WarmError,
>;

/// One cache warm the coordinator asks the executor to send.
pub struct WarmJob {
    pub session: BindIdentity,
    /// Used for spending limits, never sent to the model provider.
    pub scope: Option<broca_protocol::SessionScope>,
    /// The most recent measured size of the cached input, if the provider reported it.
    pub prefix_tokens: Option<u64>,
    /// The config the request was sent with: the provider is built from it.
    pub config: broca_records::record::RunConfig,
    pub base: WarmBase,
    /// Present only on overhaul roots; the transport must obtain permission before each send.
    pub attempt_hook: Option<Arc<dyn broca_core::run::AttemptHook>>,
}

impl WarmJob {
    /// Use the same selection for permission, dispatch and billing.
    pub(crate) fn paid_credits(&self) -> Option<broca_records::PaidCredits> {
        self.config
            .auth_selection
            .as_ref()?
            .account_decision
            .as_ref()?
            .paid_credits
    }

    pub(crate) fn request_facts(&self) -> crate::step_events::WarmRequestFacts {
        use crate::step_events::WarmRequestFacts;
        use broca_core::cache_warm::RequestContentDigests;

        // A warm selects the frozen fallback route but does not report which fallback model
        // actually served it. Do not join content digests with the source model in that case.
        let known_route = !self.base.uses_refusal_fallback();
        match &self.base {
            WarmBase::InFlight(sent) => {
                sent.facts.as_ref().map_or_else(Default::default, |facts| {
                    WarmRequestFacts::new(
                        facts.view_version,
                        known_route.then_some(&facts.content),
                        &self.config,
                    )
                })
            }
            WarmBase::Recorded(request) | WarmBase::RecordedMedia { request, .. } => {
                let content = known_route.then(|| RequestContentDigests::of(&request.opts));
                WarmRequestFacts::new(
                    request.opts.applied_view_version,
                    content.as_ref(),
                    &self.config,
                )
            }
        }
    }
}

/// Why an executor did not warm.
#[derive(Debug, Clone, PartialEq)]
pub enum WarmError {
    /// The provider, or a shape the session froze, cannot be warmed. Nothing was sent.
    Unsupported(String),
    /// The recorded request rendered to different bytes than its step sent. Nothing was sent.
    PrefixUnavailable(String),
    /// The credential now belongs to a different account than the session froze. Nothing was
    /// sent.
    AccountChanged {
        frozen: Option<String>,
        served: Option<String>,
    },
    /// The warm was sent and the provider refused it.
    Provider(Box<broca_protocol::error::ProviderError>),
    /// The check before the send held the warm back, because its model list may not be used now.
    Withheld(Box<broca_protocol::error::ProviderError>),
    /// Nothing was sent, and the next automatic refresh should still be attempted.
    SpendingCheckSkipped(String),
    /// A dependency, such as the credential source, failed before anything was sent.
    Unavailable(String),
}

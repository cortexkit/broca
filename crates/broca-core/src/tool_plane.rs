//! The tool-dispatch seam. The loop dispatches tool calls ONLY through this
//! trait, so the deterministic in-process stub and the real subc consumer
//! connection (runner → subc → AFT) are two impls of one contract, never a
//! rewrite.
//!
//! The trait deliberately models the REAL subc dispatch contract so the stub
//! can't diverge:
//!  - **batch lifecycle**: `batch_started{call_ids}` → per-call `dispatch` →
//!    `batch_finished` brackets one assistant turn's tool calls as an atomic unit.
//!  - **tool_call_id fence**: a repeated `tool_call_id` returns the PRIOR result
//!    and never re-executes — the at-most-once guarantee that lets resume safely
//!    re-dispatch a call whose result wasn't durably recorded.
//!  - **assembled result shape**: `ToolResult { tool_call_id, output, is_error }`.
//!
//! Orchestration the LOOP owns (not the plane): parallel-vs-sequential
//! (`execution_mode`), source ordering of results, the approval gate, and the
//! log durability barrier. The plane executes one call and fences it.

use async_trait::async_trait;
use broca_protocol::{BindIdentity, RunId, SessionScope};
use broca_protocol::{ToolCall, ToolCallId};
pub use broca_records::record::DispatchSchemaPin;

use crate::{capability::ToolManifest, uncut_result::UncutResult};

use broca_protocol::BatchId;

mod yield_log;
pub use yield_log::{CallYieldLog, LiveYieldLog, LiveYieldWait};

/// Per-batch dispatch context. `bind` scopes routes/capabilities to the session.
#[derive(Debug, Clone)]
pub struct BatchCtx {
    pub batch_id: BatchId,
    pub bind: BindIdentity,
    /// The run this batch belongs to. When the daemon reports the run's scope as not live, the
    /// tool plane refuses the rest of this run's calls and remembers that under this id; a
    /// later run of the same session is checked afresh.
    pub run_id: RunId,
    /// The scope the run was admitted under, as its episode's `RunStarted` froze it; `None` for
    /// an unscoped run. A plane opens every provider route for this batch under exactly this
    /// scope, and never opens an unscoped route for a scoped run.
    pub scope: Option<SessionScope>,
    /// Session-owned publication and registration, shared by ordinary and late calls. A plane
    /// captures a result's media only when this is set; without it media arrives as placeholder
    /// text.
    pub media_capture: Option<std::sync::Arc<dyn crate::tool_media::MediaCapture>>,
}

/// A durable intent's identity, prepared as part of one dispatch barrier.
#[derive(Debug, Clone)]
pub struct DispatchRegistration {
    pub tool_call_id: ToolCallId,
    pub call_key: String,
    pub approved: bool,
}

/// Ownership needed to find a call's log without consulting the run index.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct LateResultRegistration {
    pub lineage: String,
    pub call_key: String,
    pub module: String,
    pub bind: BindIdentity,
    pub scope: Option<SessionScope>,
    /// An explicit selection of a different provider, not a directly named `fed:` provider.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub routed: bool,
}

/// The intake implementation must commit and sync the entire group before returning success.
/// Registering calls does not start a feed reader: ordinary calls may never be held.
#[async_trait]
pub trait LateResultsIntake: Send + Sync {
    async fn register_group(&self, calls: &[LateResultRegistration]) -> Result<(), String>;

    /// A call that has not left the runner may have to follow its scope after the group
    /// was registered. Sync the new epoch for this key alone, including its withdrawal.
    async fn advance_unsent(
        &self,
        _original: &LateResultRegistration,
        _epoch: u64,
    ) -> Result<(), String> {
        Err("cannot update the scope of an unsent call".into())
    }

    /// Forget registrations whose calls are settled for good: called once the batch commit
    /// barrier that wrote their terminals is synced. Each pair is `(module, call_key)`. A late
    /// entry for a forgotten key is then a no-op that is acked, which is safe because nothing of
    /// that call can still be delivered.
    async fn prune(&self, _calls: &[(String, String)]) -> Result<(), String> {
        Ok(())
    }

    /// The batch committed these calls' inline terminals; none was ever provider-held.
    /// Implementations may also retire the withdrawal watches created before dispatch.
    async fn prune_inline(&self, calls: &[(String, String)]) -> Result<(), String> {
        self.prune(calls).await
    }
}

/// The first reply's durable metadata. Interim content is deliberately not representable here.
#[derive(Debug, Clone)]
pub struct ProviderHeldReply {
    pub tool_call_id: ToolCallId,
    pub call_key: String,
    pub module: String,
    pub reason: String,
    pub detail_digest: Option<String>,
}

/// The batch's single log writer acknowledges this only after the held record is synced.
#[async_trait]
pub trait ProviderHeldRecorder: Send + Sync {
    async fn sync_held(&self, reply: &ProviderHeldReply) -> Result<(), String>;
}

/// Installed together with intake before a tool route may declare held-reply support.
/// Called only after the batch has synced the held record. The implementation owns the
/// live/paused waiting slot, and returns only the eventual terminal, never interim content.
#[async_trait]
pub trait ProviderHeldLifecycle: Send + Sync {
    /// A deposited result still owned by the waiting slot. Recovery uses this only after
    /// continuation admission is refused, so recording the provider's answer needs no model
    /// credentials or renderer. The slot retains it until `terminal_synced`. The caller captures the
    /// files that came with it ([`UncutResult::capture_files`]).
    fn deposited_result(&self, _ctx: &BatchCtx, _reply: &ProviderHeldReply) -> Option<UncutResult> {
        None
    }

    /// Whether a late result for the held call `call_key` of the session `bind` was handed over
    /// and no batch has written it down yet. `true` where that isn't known: a run that is resumed
    /// for nothing only waits again.
    fn result_waits(&self, _bind: &BindIdentity, _call_key: &str) -> bool {
        true
    }

    /// The held call's late result, once there is one, with the files that came with it captured for
    /// the batch `ctx`, as those of a result that came on the call itself are.
    async fn wait(
        &self,
        ctx: &BatchCtx,
        call: &ToolCall,
        reply: &ProviderHeldReply,
    ) -> DispatchResult;

    /// The batch has synced the terminal `wait` returned for this held call. Whoever handed the
    /// late result over may now treat it as delivered (and so let the provider's entry be
    /// acked); before this point a crash could still lose it.
    async fn terminal_synced(&self, _ctx: &BatchCtx, _tool_call_id: &ToolCallId) {}

    /// The session `bind` waits for the calls whose keys are in `waiting` and for no others: a
    /// late result deposited for any other call answers one that already has a durable terminal,
    /// so no batch will take it. Forget it and tell whoever handed it over to stop waiting.
    fn settle_ended_calls(&self, _bind: &BindIdentity, _waiting: &[&str]) {}

    /// No run of the session `bind` takes its deposited late results now: the paused run they
    /// belong to could not go on. The results stay deposited, but whoever handed them over is told
    /// to stop waiting. Its provider's entry stays unacknowledged, so it is handed over again.
    fn results_not_taken(&self, _bind: &BindIdentity) {}

    /// The batch has synced the terminal of a call its provider, `carrier`, handed back for the
    /// person's steer ([`DispatchResult::Yielded`]). The provider still owes the call's own
    /// terminal, which arrives on its late-results feed and becomes a notice, so that feed must
    /// be read even though no batch waits on the call.
    async fn yielded_synced(&self, _ctx: &BatchCtx, _carrier: &str) {}

    /// Ask for a provider-held call to be released, without waiting for its reply.
    fn release_held(&self, _release: HeldRelease) {}

    /// Stop outstanding releases when the actor observes the run closing.
    fn close_held_releases(&self, _bind: &BindIdentity, _run_id: &str) {}

    /// Stop outstanding releases of a call whose answer is already saved. This does not
    /// report a synced tool terminal or settle any other call in the same batch.
    fn close_call_release(&self, _module: &str, _call_key: &str) {}

    /// Stop every release of the session `bind`, which is leaving this process: shut down,
    /// expired, released or moved.
    fn close_session_releases(&self, _bind: &BindIdentity) {}

    /// Best-effort provider withdrawal after the run's seal is durable. A transport failure
    /// cannot reopen the call; late entries for it are already no-ops.
    async fn withdraw_held(&self, _call: &ProviderHeldReply) -> Result<(), String> {
        Ok(())
    }

    /// Record a live withdrawal's final answer independently of the original request. Only a
    /// final answer settles the withdrawal in the outbox; otherwise it can be attempted again.
    async fn live_withdrawal_finished(
        &self,
        _module: &str,
        _call_key: &str,
        _answer: Option<serde_json::Value>,
    ) {
    }

    /// The batch has synced the end of a held call that it closed because the run's scope ended.
    /// Keep that its provider is to stop, and ask it to without waiting for its reply. The run's
    /// records don't show that a withdrawal is owed, as they do after a cancel, so only what is
    /// kept here does.
    async fn withdraw_after_scope_end(&self, _call: &ProviderHeldReply) -> Result<(), String> {
        Ok(())
    }

    /// A run of the session `bind` starts, so its scope is live. Withdrawals that its provider
    /// couldn't be asked for because the scope had ended can go through now.
    fn run_starts(&self, _bind: &BindIdentity) {}
}

#[derive(Clone, Copy)]
pub struct DispatchKey<'a> {
    pub call_key: &'a str,
    pub held_recorder: Option<&'a dyn ProviderHeldRecorder>,
}

/// A failure of the tool PLANE itself (transport/route), distinct from a tool
/// EXECUTION failure (which is a `ToolResult { is_error }`, conversation data).
/// The loop stays graceful on these — it synthesizes `is_error` results so the
/// model can adapt; it never hangs or crashes the run.
#[derive(Debug, Clone)]
pub enum ToolPlaneError {
    /// A terminal provider refusal that another attempt on the same route cannot repair.
    Permanent {
        code: String,
        detail: Option<serde_json::Value>,
    },
    /// The plane could not reach the executor after its bounded transport retry
    /// (subc unreachable / route gone / timeout).
    Unavailable(String),
    /// A tool route's open kept being refused with a module-availability code
    /// (`target_unavailable`, `module_reloading`, `module_warming`, `module_timeout`)
    /// for the whole tool-dispatch patience, so the module is restarting or down.
    /// Proven undelivered: nothing was sent. The loop reports it with the stable
    /// `tool plane unavailable` message plus this attribution, so the model can retry
    /// rather than give up.
    ModuleUnavailable {
        module: String,
        code: String,
        detail: String,
    },
    /// A scoped run's route could not be opened for a reason to do with its scope, named by
    /// `code`: `scope_unsupported` (the daemon does not admit scoped routes),
    /// `scope_unverifiable` (the scope's state could not be confirmed), or a refusal the daemon
    /// never lifts for this scope, such as `scope_not_live` or `scope_ended`. Nothing was sent.
    ScopeRefused { code: String, detail: String },
    /// A route of this session closed while no call was in flight on it, and the daemon says
    /// (asked with `scope.describe`) that the scope or its parent is gone (`reason`: `scope_ended`, `scope_not_live` or
    /// `scope_parent_ended`). The loop gives every call of the batch a `route_drained` result
    /// naming `reason` and ends the run (llm-runner `scope_ended`). Nothing was sent.
    ScopeDrained { reason: String },
}

/// A run's own scope ending is a host stop, not a tool outcome. A live, changed, or
/// unverifiable scope does not establish that the host stopped. See llm-runner §14.6 and
/// `docs/durability-contract.md` for how the batch closes when the scope ends.
pub fn scope_has_ended(reason: &str) -> bool {
    matches!(
        reason,
        "scope_ended" | "scope_not_live" | "scope_parent_ended"
    )
}

impl ToolPlaneError {
    /// Proof from a scope describe or route-open refusal that the run's scope ended.
    pub fn ended_scope_reason(&self) -> Option<&str> {
        match self {
            Self::ScopeDrained { reason } => Some(reason),
            Self::ScopeRefused { code, .. } if scope_has_ended(code) => Some(code),
            _ => None,
        }
    }
}

impl std::fmt::Display for ToolPlaneError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Permanent { code, detail } => {
                write!(f, "permanent tool-provider refusal: {code}")?;
                if let Some(detail) = detail { write!(f, " — {detail}")?; }
                Ok(())
            }
            // This text reaches the MODEL as a synthesized tool result, and it is the only
            // account of the failure a caller gets. "tool plane unavailable" alone cost a
            // peer a two-module trace with error-byte capture to learn that their bind had
            // been REJECTED and by whom -- the message named a missing capability and hid
            // both the refusal and its source. Keep whatever the plane reports verbatim.
            ToolPlaneError::Unavailable(m) => {
                write!(
                    f,
                    "tool plane unavailable (route bind or transport failed): {m}"
                )
            }
            ToolPlaneError::ScopeRefused { code, detail } => write!(f, "{code}: {detail}"),
            ToolPlaneError::ScopeDrained { reason } => write!(
                f,
                "route_drained: the session's scope route was closed ({reason}); nothing was sent"
            ),
            ToolPlaneError::ModuleUnavailable {
                module,
                code,
                detail,
            } => write!(
                f,
                "tool plane unavailable (module '{module}' is restarting or unavailable; nothing was sent): {code} {detail}"
            ),
        }
    }
}

impl std::error::Error for ToolPlaneError {}

/// Project the detail of a new refusal for a tool result without changing the source.
/// Omit only the top-level `causes` member; it is for people, not the model.
pub fn model_refusal_detail(
    detail: Option<&serde_json::Value>,
) -> Option<std::borrow::Cow<'_, serde_json::Value>> {
    use std::borrow::Cow;

    let detail = detail?;
    match detail {
        serde_json::Value::Object(fields) if fields.contains_key("causes") => {
            if fields.len() == 1 {
                return None;
            }
            let mut fields = fields.clone();
            fields.remove("causes");
            Some(Cow::Owned(serde_json::Value::Object(fields)))
        }
        _ => Some(Cow::Borrowed(detail)),
    }
}

/// Keep terminal refusal attribution in conversation data instead of calling it an outage.
pub fn permanent_refusal_output(
    code: &str,
    detail: Option<&serde_json::Value>,
) -> broca_protocol::ToolOutput {
    broca_protocol::ToolOutput::Json {
        value: serde_json::json!({"class":"permanent", "code":code, "detail":model_refusal_detail(detail)}).into(),
    }
}

/// The outcome of dispatching ONE call. The durability barrier needs to know
/// whether a side effect could have occurred, so a plane failure is NOT a single
/// opaque error — it is classified by whether the request LEFT the process:
///  - `Completed`  — a definite assembled result (the tool ran; `is_error` may be
///    set by the tool itself). Like every result here, it has yet to go through its
///    post-tool hooks and the cut to the model's limits ([`UncutResult`]).
///  - `NotSent`    — the request never left the process (connect failed / route
///    gone / refused before send). SAFE: no side effect occurred → the loop makes a
///    normal `is_error` result the model can retry.
///  - `SentButOutcomeUnknown` — the request WAS sent but no result came back
///    (timeout / connection reset / executor crash AFTER send). The side effect
///    may have applied. The model gets an `outcome_unknown` result that warns it to check
///    before trying again. The runner never retries this call.
#[derive(Debug, Clone)]
pub enum DispatchResult {
    Completed(UncutResult),
    /// The provider received the call and refused it with a refusal whose code and detail the
    /// call's outcome records, so the control lane can name it: today only
    /// `tool_major_changed`, the provider now serving a different major of the tool. `result`
    /// is the error result the model sees; `detail` is [`refusal_detail`]. Like any refusal of
    /// a received call, it is never re-sent.
    Refused {
        result: UncutResult,
        code: String,
        detail: serde_json::Value,
    },
    NotSent {
        reason: String,
    },
    SentButOutcomeUnknown {
        reason: String,
    },
    /// The route the call was to use, opened under the run's scope, closed while the call was in
    /// flight. `reason` names what the daemon said about the scope when asked
    /// (`scope.describe`): the scope or its parent is gone, the scope is now bound to a different
    /// agent so a fresh route would carry another identity (`scope_agent_changed`), or the
    /// scope's state could not be confirmed (`scope_unverifiable`). Whether the request had
    /// left decides the outcome, not the reason:
    ///  - `sent: false` — the request never left: the call gets `route_drained` naming the
    ///    reason and is never re-dispatched, not even on a fresh route;
    ///  - `sent: true` — the request left and no result came back: the model gets
    ///    `outcome_unknown`, naming why the route closed.
    ScopeDrained {
        reason: String,
        sent: bool,
    },
    /// The call was handed back for the person's steer (llm-runner `call_yield`): `result` is
    /// the interim content the provider answered the yield with, and it is the call's result
    /// from now on. The work goes on at `carrier`, the call's provider, whose later terminal for
    /// the call reaches the session as a notice.
    Yielded {
        result: UncutResult,
        carrier: String,
    },
}

/// What the outcome of a call its provider refused records as its detail: the provider that
/// refused it and the refusal's own detail, `{provider, refusal}`. A `tool_major_changed`
/// refusal's detail is `{tool, expected, current}`, the pin the call carried and the provider's
/// current one.
pub fn refusal_detail(provider: &str, detail: Option<&serde_json::Value>) -> serde_json::Value {
    let mut recorded = serde_json::Map::new();
    recorded.insert("provider".into(), provider.into());
    if let Some(detail) = detail {
        recorded.insert("refusal".into(), detail.clone());
    }
    serde_json::Value::Object(recorded)
}

/// [`refusal_detail`] of a refusal whose text a hook replaced or withheld. The provider's own detail
/// may repeat what the hook took out, so only the call's `tool` and well-formed pins of it stay.
pub fn refusal_pins(detail: &serde_json::Value, tool: &str) -> serde_json::Value {
    use cortexkit_role_tool_provider::{call::VersionedSchemaPin, catalog::is_schema_digest};
    let mut kept = detail.clone();
    if let Some(refusal) = kept.get_mut("refusal") {
        match refusal.as_object_mut() {
            Some(members) => members.retain(|name, value| match (name.as_str(), value.as_str()) {
                ("tool", Some(named)) => named == tool,
                ("expected" | "current", Some(pin)) => {
                    is_schema_digest(pin)
                        || VersionedSchemaPin::parse(pin).is_ok_and(|pin| pin.tool() == tool)
                }
                _ => false,
            }),
            None => *refusal = serde_json::json!({}),
        }
    }
    kept
}

/// Run signals carried to an approved adapter's final physical-send boundary.
/// Clones observe the same tokens while route and flow-control waits are pending.
#[derive(Clone, Default)]
pub struct DispatchSignals {
    cancel: Option<tokio_util::sync::CancellationToken>,
    stop: Option<tokio_util::sync::CancellationToken>,
    accepting_drain: Option<tokio_util::sync::CancellationToken>,
    /// The run's absolute step deadline, carried so the route-open wait in front of the send
    /// ends with it (see [`ToolOpenGuard`]). It never makes an enqueued call count as unsent.
    deadline: Option<tokio::time::Instant>,
    steer_yields: Option<SteerYields>,
    observation: Option<std::sync::Arc<DispatchObservation>>,
    release_baseline: Option<u64>,
    call_step: Option<CallStepSource>,
}

type CallStepSource =
    std::sync::Arc<dyn Fn() -> cortexkit_role_tool_provider::call::CallStep + Send + Sync>;

#[derive(Clone, Default)]
struct DispatchObservation {
    dispatched_at: std::sync::OnceLock<u64>,
    live_withdrawal: Option<LiveWithdrawalReport>,
}

#[derive(Clone)]
pub struct LiveWithdrawalReport {
    pub lifecycle: std::sync::Arc<dyn ProviderHeldLifecycle>,
    pub module: String,
    pub federated: bool,
}

impl DispatchSignals {
    /// The reason for this run's immediate cancellation, if it is due to a person's Stop.
    pub fn person_stop(&self) -> Option<&'static str> {
        use cortexkit_role_tool_provider::withdraw::withdraw_reasons::PERSON_STOPPED;
        (self
            .cancel
            .as_ref()
            .is_some_and(tokio_util::sync::CancellationToken::is_cancelled)
            && self.steer_yields.as_ref().is_some_and(|state| {
                state.0.borrow().cancel_reason.as_deref() == Some(PERSON_STOPPED)
            }))
        .then_some(PERSON_STOPPED)
    }

    pub fn new(
        cancel: Option<&tokio_util::sync::CancellationToken>,
        stop: Option<&tokio_util::sync::CancellationToken>,
    ) -> Self {
        Self {
            cancel: cancel.cloned(),
            stop: stop.cloned(),
            accepting_drain: None,
            deadline: None,
            steer_yields: None,
            observation: None,
            release_baseline: None,
            call_step: None,
        }
    }

    pub fn with_live_withdrawal(mut self, report: Option<LiveWithdrawalReport>) -> Self {
        if let Some(report) = report {
            let observation = self.observation.get_or_insert_with(Default::default);
            std::sync::Arc::make_mut(observation).live_withdrawal = Some(report);
        }
        self
    }

    pub fn live_withdrawal(&self) -> Option<LiveWithdrawalReport> {
        self.observation.as_ref()?.live_withdrawal.clone()
    }

    /// Read the model position and its latest durable sibling results at enqueue.
    pub fn call_step(&self) -> Option<cortexkit_role_tool_provider::call::CallStep> {
        self.call_step.as_ref().map(|read| read())
    }

    /// The hand-back requests the run has taken so far, or `None` when it takes none.
    pub fn steer_yields_seen(&self) -> Option<u64> {
        self.steer_yields
            .as_ref()
            .map(|steers| steers.0.borrow().count())
    }

    /// A fresh observation for one attempt, rather than one shared by a batch's calls.
    pub fn observing_dispatch(mut self) -> Self {
        let report = self.live_withdrawal();
        self.observation = self.steer_yields.as_ref().map(|_| Default::default());
        self = self.with_live_withdrawal(report);
        self
    }

    /// Capture the count at the transport's enqueue boundary.
    pub fn observe_dispatch(&self) -> Option<u64> {
        self.observe_dispatch_with(None).0
    }

    /// Register the diagnostic waiter at the same boundary as the live steer count.
    pub fn observe_dispatch_with(
        &self,
        log: Option<LiveYieldLog>,
    ) -> (Option<u64>, Option<LiveYieldWait>) {
        let Some(steers) = &self.steer_yields else {
            return (None, None);
        };
        let state = steers.0.borrow();
        let seen = state.count();
        if let Some(observation) = &self.observation {
            let _ = observation.dispatched_at.set(seen);
        }
        (Some(seen), log.map(|log| state.live_waiters.register(log)))
    }

    /// Both live and held calls must answer a message that arrived while the model
    /// was still writing the call. Only steers taken by the step have been seen.
    /// A caller without a step boundary watches from dispatch instead.
    pub fn yield_baseline(&self, at_dispatch: u64) -> u64 {
        self.release_baseline.unwrap_or(at_dispatch)
    }

    /// Recheck after the hold is durable, including steers during preparation and route open.
    pub fn steer_since_dispatch(&self) -> Option<SteerYield> {
        let seen = self.observation.as_ref()?.dispatched_at.get()?;
        let state = self.steer_yields.as_ref()?.0.borrow();
        (state.count() > self.yield_baseline(*seen)).then_some(state.reason)
    }

    /// Resolves with the reason for a hand-back request after the `seen`-th, or
    /// waits indefinitely if there can be no further requests.
    pub async fn steer_yield_after(&self, seen: u64) -> SteerYield {
        self.live_steer_yield_after(seen, None).await.1
    }

    /// Return the count with its reason. Reading the count again after the
    /// provider answers could skip a message that arrived during the request.
    pub async fn live_steer_yield_after(
        &self,
        seen: u64,
        waiter: Option<&LiveYieldWait>,
    ) -> (u64, SteerYield) {
        let Some(SteerYields(steers)) = &self.steer_yields else {
            return std::future::pending().await;
        };
        let mut steers = steers.clone();
        if let Ok(state) = steers.wait_for(|state| state.count() > seen).await {
            if let Some(waiter) = waiter {
                waiter.requested(state.count());
            }
            return (state.count(), state.reason);
        }
        std::future::pending().await
    }
    pub fn interrupted(&self) -> bool {
        self.cancel
            .as_ref()
            .is_some_and(tokio_util::sync::CancellationToken::is_cancelled)
            || self
                .stop
                .as_ref()
                .is_some_and(tokio_util::sync::CancellationToken::is_cancelled)
    }
    pub async fn cancelled(&self) {
        async fn wait(token: Option<&tokio_util::sync::CancellationToken>) {
            match token {
                Some(token) => token.cancelled().await,
                None => std::future::pending().await,
            }
        }
        tokio::select! {
            _ = wait(self.cancel.as_ref()) => {}
            _ = wait(self.stop.as_ref()) => {}
        }
    }

    /// Cancel an already-enqueued call only for an explicit caller decision.
    /// Graceful stop prevents new dispatches but lets in-flight work finish within grace;
    /// the run actor aborts the dispatch task if that grace expires.
    pub async fn caller_cancelled(&self) {
        match &self.cancel {
            Some(token) => token.cancelled().await,
            None => std::future::pending().await,
        }
    }

    /// A graceful runner stop, distinct from the person's decision to cancel the call.
    pub async fn stopping(&self) {
        match &self.stop {
            Some(token) => token.cancelled().await,
            None => std::future::pending().await,
        }
    }

    /// Either drain can ask a yield-capable provider to hand back its call. The accepting
    /// signal is separate from `stop` so it never cuts a route open or a send short.
    pub async fn restart_yield_requested(&self) {
        let Some(drain) = &self.accepting_drain else {
            return self.stopping().await;
        };
        tokio::select! {
            _ = self.stopping() => {}
            _ = drain.cancelled() => {}
        }
    }
}

impl From<&DispatchSignals> for ToolOpenGuard {
    /// The approved path already carries run signals to its send boundary; the same tokens
    /// and the same absolute deadline bound its route-open wait.
    fn from(signals: &DispatchSignals) -> Self {
        Self {
            cancel: signals.cancel.clone(),
            stop: signals.stop.clone(),
            accepting_drain: signals.accepting_drain.clone(),
            steer_yields: signals.steer_yields.clone(),
            deadline: signals.deadline,
            release_baseline: signals.release_baseline,
            call_step: signals.call_step.clone(),
            sends_nothing: false,
        }
    }
}

/// Why an admitted steer asks waiting calls to hand back.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum SteerYield {
    #[default]
    PersonMessage,
    UrgentNotice,
}

impl SteerYield {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::PersonMessage => "person_message",
            Self::UrgentNotice => "urgent_notice",
        }
    }
}

/// Per-run tool control facts. The hand-back count and cancel reason change only after the
/// triggering steer or cancel is durable.
#[derive(Clone, Debug, Default)]
pub struct SteerYieldState {
    count: u64,
    reason: SteerYield,
    cancel_reason: Option<String>,
    live_waiters: yield_log::LiveYieldWaiters,
}

impl SteerYieldState {
    /// Publish the durable cancel reason before waking the run's pending tool requests.
    pub fn note_cancel_reason(&mut self, reason: Option<String>) {
        if self.cancel_reason.is_none() {
            self.cancel_reason = reason;
        }
    }

    pub fn record(&mut self, reason: SteerYield) {
        self.count += 1;
        self.reason = reason;
        self.live_waiters.admitted(Some((self.count, reason)));
    }

    pub fn log_non_person_steer(&self) {
        self.live_waiters.admitted(None);
    }

    pub fn count(&self) -> u64 {
        self.count
    }
}

/// A durable hold that a steer may release under the call's original bind.
pub struct HeldRelease {
    pub call: LateResultRegistration,
    pub tool_call_id: ToolCallId,
    pub run_id: RunId,
    pub session_identity: bool,
    pub reason: SteerYield,
}

impl HeldRelease {
    pub fn yield_log(&self) -> CallYieldLog {
        CallYieldLog::new(
            &self.call.bind,
            &self.run_id.0,
            &self.tool_call_id.0,
            &self.call.module,
        )
    }

    pub fn log_skipped(&self, cause: &'static str) {
        self.yield_log()
            .skipped("held_release", self.reason.as_str(), cause);
    }
}

/// A claim can be cancelled by the run, or blocked by a withdrawal that already owns the call.
#[derive(Default)]
pub struct HeldReleaseGuard {
    pub cancel: tokio_util::sync::CancellationToken,
    withdrawal_clear: Option<Box<dyn Fn() -> bool + Send + Sync>>,
}

impl HeldReleaseGuard {
    pub fn new(withdrawal_clear: impl Fn() -> bool + Send + Sync + 'static) -> Self {
        Self {
            cancel: Default::default(),
            withdrawal_clear: Some(Box::new(withdrawal_clear)),
        }
    }

    pub fn is_open(&self) -> bool {
        !self.cancel.is_cancelled() && self.withdrawal_clear.as_ref().is_none_or(|check| check())
    }
}

/// Delivery evidence, not a tool result. After enqueue, silence does not prove non-delivery.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum HeldReleaseDelivery {
    /// No request reached the provider and the hold may still be released.
    Retryable,
    Undelivered,
    Sent,
    Accepted,
}

/// Each call watches for steers the step has not taken.
#[derive(Clone, Debug)]
pub struct SteerYields(pub tokio::sync::watch::Receiver<SteerYieldState>);

/// What ends a tool-dispatch route-open wait early: the run's cancel and stop/shutdown
/// tokens, and the run's absolute step deadline when it has one. A batch builds one guard
/// and hands the same guard to its batch start and to every call, so every route-open wait
/// of the batch (first open and every re-open) ends at the same instant. Carried separately
/// from [`DispatchSignals`] (which guards the physical send) so planes whose opens never
/// wait keep ignoring it; [`ToolOpenGuard::signals`] gives the matching send guard. Clones
/// observe the same tokens while the wait is pending.
#[derive(Clone, Default)]
pub struct ToolOpenGuard {
    cancel: Option<tokio_util::sync::CancellationToken>,
    stop: Option<tokio_util::sync::CancellationToken>,
    accepting_drain: Option<tokio_util::sync::CancellationToken>,
    steer_yields: Option<SteerYields>,
    release_baseline: Option<u64>,
    call_step: Option<CallStepSource>,
    sends_nothing: bool,
    /// The run's step deadline, as an absolute instant: no route-open wait of the batch, and
    /// no open attempt in flight, outlasts it. `None` when the run has none, which leaves the
    /// plane's own patience as the only bound.
    pub deadline: Option<tokio::time::Instant>,
}
impl ToolOpenGuard {
    /// The same guard ending at the absolute `deadline` (the run's step deadline).
    pub fn with_deadline(mut self, deadline: Option<tokio::time::Instant>) -> Self {
        self.deadline = deadline;
        self
    }

    pub fn new(
        cancel: Option<&tokio_util::sync::CancellationToken>,
        stop: Option<&tokio_util::sync::CancellationToken>,
    ) -> Self {
        Self {
            cancel: cancel.cloned(),
            stop: stop.cloned(),
            accepting_drain: None,
            steer_yields: None,
            release_baseline: None,
            call_step: None,
            sends_nothing: false,
            deadline: None,
        }
    }
    /// The same guard for a batch taken up again only for the late results of calls that their
    /// providers hold. It sends nothing, so its start opens no route and doesn't ask about the
    /// run's scope.
    pub fn sending_nothing(mut self) -> Self {
        self.sends_nothing = true;
        self
    }

    pub fn sends_nothing(&self) -> bool {
        self.sends_nothing
    }

    /// The same guard, observing steers its calls hand back on.
    pub fn with_steer_yields(mut self, steer_yields: Option<SteerYields>) -> Self {
        self.steer_yields = steer_yields;
        self
    }

    /// Freeze the hand-back baseline when the step takes its pending steers.
    /// Every call of this step keeps it, even if its route must reopen.
    pub fn at_step_start(mut self) -> Self {
        self.release_baseline = self
            .steer_yields
            .as_ref()
            .map(|steers| steers.0.borrow().count());
        self
    }

    /// The baseline for a step this run task resumes without writing its start: the step took
    /// its pending steers in an earlier task, and every steer this task's fresh counter holds
    /// arrived after that, undelivered.
    pub fn at_resumed_step(mut self) -> Self {
        self.release_baseline = self.steer_yields.as_ref().map(|_| 0);
        self
    }

    /// The baseline the step's start took, for a step entered again after an account move.
    pub fn release_baseline(&self) -> Option<u64> {
        self.release_baseline
    }

    /// The same guard with the baseline `release_baseline` an earlier entry of its step took.
    pub fn with_release_baseline(mut self, release_baseline: Option<u64>) -> Self {
        self.release_baseline = release_baseline.filter(|_| self.steer_yields.is_some());
        self
    }

    /// Carry the accepting drain to the reply watcher of a dispatched call and to the wait for an
    /// ended scope ([`Self::drain_token`]). It cuts no route open and no send short.
    pub fn with_accepting_drain(
        mut self,
        drain: Option<&tokio_util::sync::CancellationToken>,
    ) -> Self {
        self.accepting_drain = drain.cloned();
        self
    }

    /// Attach one model call's position reader, not a snapshot taken before route or queue waits.
    pub fn with_call_step(
        mut self,
        read: impl Fn() -> cortexkit_role_tool_provider::call::CallStep + Send + Sync + 'static,
    ) -> Self {
        self.call_step = Some(std::sync::Arc::new(read));
        self
    }

    /// The send-boundary signals matching this guard: the same tokens and deadline, for
    /// the physical enqueue that follows the open.
    pub fn signals(&self) -> DispatchSignals {
        DispatchSignals {
            cancel: self.cancel.clone(),
            stop: self.stop.clone(),
            accepting_drain: self.accepting_drain.clone(),
            deadline: self.deadline,
            steer_yields: self.steer_yields.clone(),
            observation: None,
            release_baseline: self.release_baseline,
            call_step: self.call_step.clone(),
        }
    }
    pub fn cancel_token(&self) -> Option<tokio_util::sync::CancellationToken> {
        self.cancel.clone()
    }
    pub fn stop_token(&self) -> Option<tokio_util::sync::CancellationToken> {
        self.stop.clone()
    }
    /// The accepting drain, which ends a run's wait for its ended scope.
    pub fn drain_token(&self) -> Option<tokio_util::sync::CancellationToken> {
        self.accepting_drain.clone()
    }
    pub fn interrupted(&self) -> bool {
        self.cancel
            .as_ref()
            .is_some_and(tokio_util::sync::CancellationToken::is_cancelled)
            || self
                .stop
                .as_ref()
                .is_some_and(tokio_util::sync::CancellationToken::is_cancelled)
    }
    pub async fn cancelled(&self) {
        async fn wait(token: Option<&tokio_util::sync::CancellationToken>) {
            match token {
                Some(token) => token.cancelled().await,
                None => std::future::pending().await,
            }
        }
        tokio::select! {
            _ = wait(self.cancel.as_ref()) => {}
            _ = wait(self.stop.as_ref()) => {}
        }
    }
}

pub use broca_records::{record::FrozenProviderDeclarations, record::PlanManifest};

/// One tool's current definition, which a run at a prefix rebuild takes in place of the one
/// its session froze ([`ToolPlane::compatible_tools`]).
#[derive(Debug, Clone, PartialEq)]
pub struct CompatibleTool {
    /// The plan provider serving the tool.
    pub provider: String,
    /// The tool as the provider's catalog now answers it, under the same name.
    pub tool: broca_protocol::request::Tool,
    /// Its pin under that definition: the same major, the current digest and semantics.
    pub pin: DispatchSchemaPin,
}

/// The tool-dispatch contract. One batch = one assistant turn's tool calls.
#[async_trait]
pub trait ToolPlane: Send + Sync {
    /// Read only transport declarations for a fresh run. Legacy storage and resumed runs do
    /// not call this hook; adapters without discovery retain the plan's frozen declarations.
    /// `asked_by` is the module waiting for this run to start: it sent the run's message and is
    /// answered once the start is durable, so an adapter must not wait for it in turn.
    async fn run_transport(
        &self,
        _bind: &BindIdentity,
        _scope: Option<&broca_protocol::SessionScope>,
        _manifest: &broca_records::record::PlanManifest,
        _asked_by: Option<&str>,
    ) -> std::collections::BTreeMap<String, broca_records::record::FrozenProviderDeclarations> {
        Default::default()
    }

    /// The current definitions of `manifest`'s versioned tools that a fresh run at a prefix
    /// rebuild takes (llm-runner `tool_versions`): each tool whose provider now serves the same
    /// major as its frozen pin, under a different description, input schema or schema digest.
    /// Read from what [`Self::run_transport`] just gave the same run (the same `bind`,
    /// `scope` and `manifest`), so it asks no provider again and never takes what another
    /// session's read returned. A tool whose provider could not be read, or that changed
    /// major, is not listed and keeps its frozen definition. Adapters without discovery list
    /// none.
    async fn compatible_tools(
        &self,
        _bind: &BindIdentity,
        _scope: Option<&broca_protocol::SessionScope>,
        _manifest: &broca_records::record::PlanManifest,
    ) -> Vec<CompatibleTool> {
        Vec::new()
    }

    /// Saves the whole text of the results of `bind`'s calls that are cut, where the tool that
    /// `manifest` names for it ([`ToolManifest::output_reader`]) opens it. `None` when no tool can,
    /// or when this plane saves nothing.
    async fn output_saver(
        &self,
        _bind: &BindIdentity,
        _manifest: &ToolManifest,
    ) -> Option<crate::saved_output::OutputSaver> {
        None
    }

    /// Prepare routing state for this batch before dispatch starts. `calls` is
    /// the full set in this batch, and `manifest` is the immutable tool manifest captured when
    /// the run was admitted. On `Err` the loop synthesizes `is_error` results for every
    /// call so the batch fails gracefully.
    async fn batch_started(
        &self,
        ctx: &BatchCtx,
        calls: &[ToolCall],
        manifest: &ToolManifest,
    ) -> Result<(), ToolPlaneError>;

    /// Dispatch ONE tool call and return its outcome. FENCES by `tool_call_id`: a
    /// repeated id returns the prior result and does NOT re-execute (at-most-once).
    /// Tool EXECUTION failures come back as `Completed(ToolResult { is_error })`
    /// (conversation data); a PLANE failure is classified `NotSent` (safe — never
    /// left) vs `SentButOutcomeUnknown`
    /// (ambiguous — side effect may have applied) so the loop can treat each case
    /// correctly (retry the safe one, stop the run on the ambiguous one).
    async fn dispatch(&self, ctx: &BatchCtx, call: &ToolCall) -> DispatchResult;

    /// Register every eligible key in one synced intake transaction before dispatching
    /// any member of the group. Adapters without late results keep their existing path.
    async fn register_dispatch_group(
        &self,
        _ctx: &BatchCtx,
        _calls: &[DispatchRegistration],
    ) -> Result<(), ToolPlaneError> {
        Ok(())
    }

    async fn dispatch_keyed(
        &self,
        ctx: &BatchCtx,
        call: &ToolCall,
        _key: DispatchKey<'_>,
    ) -> DispatchResult {
        self.dispatch(ctx, call).await
    }

    async fn dispatch_approved_keyed(
        &self,
        ctx: &BatchCtx,
        call: &ToolCall,
        args_jcs: &str,
        key: DispatchKey<'_>,
        signals: &DispatchSignals,
    ) -> DispatchResult {
        self.dispatch_approved(ctx, call, args_jcs, key.call_key, signals)
            .await
    }

    /// Dispatch approved arguments without parsing and reserializing them. Adapters must
    /// preserve `args_jcs` verbatim and forward the deferred call's `call_key`. Core verifies
    /// that the answer binds to these arguments; consent issues no tool token. The approval
    /// digest remains durable history, not provider request data.
    /// Check `signals` after all pre-send waits, immediately before the physical
    /// request. An interrupted unsent request returns `NotSent`, never Unknown.
    /// Until the daemon installs an approval-capable adapter, approval fails closed.
    async fn dispatch_approved(
        &self,
        _ctx: &BatchCtx,
        _call: &ToolCall,
        _args_jcs: &str,
        _call_key: &str,
        _signals: &DispatchSignals,
    ) -> DispatchResult {
        DispatchResult::NotSent {
            reason: "approved_dispatch_unavailable".into(),
        }
    }

    /// The tool provider module the call `tool_call_id` will be sent to, as resolved by
    /// [`batch_started`](Self::batch_started), or `None` when the plane routes calls to no
    /// module (an in-process plane) or the call resolves to no module and will fail without
    /// being sent. The loop records it on the call's dispatch intent, which `session.read`
    /// reports as the call's `dispatched_to`. Asked after `batch_started` and before the intent
    /// is written, so it must answer from state `batch_started` already settled.
    fn dispatch_target(&self, _ctx: &BatchCtx, _tool_call_id: &ToolCallId) -> Option<String> {
        None
    }

    /// The provider definition frozen for this call. In-process and legacy
    /// non-plan tools have no catalog semantics to report, so their pin is unknown.
    fn dispatch_schema_pin(
        &self,
        _ctx: &BatchCtx,
        _tool_call_id: &ToolCallId,
        _tool: &str,
    ) -> Option<broca_records::record::DispatchSchemaPin> {
        None
    }

    /// Close a batch — modelling `tool_batch_finished{batch_id}`.
    async fn batch_finished(&self, ctx: &BatchCtx) -> Result<(), ToolPlaneError>;

    /// batch_started with an early-exit guard for the route-open wait: run cancel or
    /// stop/shutdown ends the wait at once instead of holding the tool-dispatch
    /// patience. Planes whose opens never wait keep the default, which ignores the guard.
    async fn batch_started_guarded(
        &self,
        ctx: &BatchCtx,
        calls: &[ToolCall],
        manifest: &ToolManifest,
        guard: &ToolOpenGuard,
    ) -> Result<(), ToolPlaneError> {
        let _ = guard;
        self.batch_started(ctx, calls, manifest).await
    }

    /// dispatch/dispatch_keyed with the same early-exit guard for the route-open wait.
    /// `key` selects the keyed form, as dispatch_keyed does. Planes whose dispatch
    /// never waits keep the default.
    async fn dispatch_guarded(
        &self,
        ctx: &BatchCtx,
        call: &ToolCall,
        key: Option<DispatchKey<'_>>,
        guard: &ToolOpenGuard,
    ) -> DispatchResult {
        let _ = guard;
        match key {
            Some(key) => self.dispatch_keyed(ctx, call, key).await,
            None => self.dispatch(ctx, call).await,
        }
    }

    /// Send a routed call only if the open batch still resolves to the recorded target.
    async fn dispatch_to_recorded_target(
        &self,
        ctx: &BatchCtx,
        call: &ToolCall,
        target: &str,
        key: DispatchKey<'_>,
        guard: &ToolOpenGuard,
    ) -> DispatchResult {
        if self.dispatch_target(ctx, &call.tool_call_id).as_deref() != Some(target) {
            return DispatchResult::NotSent {
                reason: "recorded tool target could not be verified".into(),
            };
        }
        self.dispatch_guarded(ctx, call, Some(key), guard).await
    }
}

/// An error shown to the model may be synthesized before any provider request, so
/// execution feedback must distinguish actual execution from the displayed result.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ApprovalExecution {
    Executed,
    ApprovedNotExecuted,
    OutcomeUnknown,
}

#[cfg(test)]
mod release_baseline_tests {
    use super::*;

    #[test]
    fn permanent_refusal_model_text_only_omits_top_level_causes() {
        use serde_json::json;

        let nested = json!({"nested":{"causes":["nested"],"pin":"abc"},"role":"tool-provider"});
        let mut with_causes = nested.clone();
        with_causes["causes"] = json!(["app-only"]);
        let string = json!(r#"{"causes":["string contents"]}"#);
        for (detail, expected) in [
            (None, json!(null)),
            (Some(json!({})), json!({})),
            (Some(json!({"causes":["app-only"]})), json!(null)),
            (Some(with_causes), nested),
            (Some(string.clone()), string),
        ] {
            let output = permanent_refusal_output("tool_role_not_declared", detail.as_ref());
            assert_eq!(
                output.model_text(),
                json!({"class":"permanent", "code":"tool_role_not_declared", "detail":expected})
                    .to_string(),
                "{detail:?}"
            );
        }
    }

    #[test]
    fn only_the_tool_and_its_pins_stay_of_a_refusal_that_a_hook_changed() {
        let digest = "a".repeat(64);
        let pin = format!("tp1:read:{digest}:1");
        let pins = serde_json::json!({"tool": "read", "expected": pin, "current": digest});
        let mut sent = pins.clone();
        sent["message"] = "sk-live".into();
        let mut detail = super::refusal_detail("aft", Some(&sent));
        detail["routed_target"] = true.into();
        let mut kept = super::refusal_detail("aft", Some(&pins));
        kept["routed_target"] = true.into();
        assert_eq!(super::refusal_pins(&detail, "read"), kept);

        // None of these is what its name says, so each may be the provider's own words.
        let words = serde_json::json!({"tool": "sk", "expected": "sk", "current": {"a": "sk"}});
        for sent in [words, "sk".into()] {
            let detail = super::refusal_detail("aft", Some(&sent));
            let kept = super::refusal_detail("aft", Some(&serde_json::json!({})));
            assert_eq!(super::refusal_pins(&detail, "read"), kept);
        }
    }

    /// A steer admitted after the step started, while the call was still being prepared or its
    /// route reopened, was not delivered at that step. The hold that call later becomes must
    /// still be released for it, although the send's own count already includes it.
    #[test]
    fn a_steer_between_step_start_and_send_still_releases_the_hold() {
        let (steers, watched) = tokio::sync::watch::channel(SteerYieldState::default());
        let guard = ToolOpenGuard::new(None, None)
            .with_steer_yields(Some(SteerYields(watched)))
            .at_step_start();
        steers.send_modify(|state| state.record(SteerYield::UrgentNotice));
        // Each attempt, the first open and any reopen, observes its own enqueue.
        for _ in 0..2 {
            let signals = guard.signals().observing_dispatch();
            assert_eq!(signals.observe_dispatch(), Some(1));
            assert_eq!(
                signals.steer_since_dispatch(),
                Some(SteerYield::UrgentNotice)
            );
        }
        let unsteered = ToolOpenGuard::new(None, None)
            .with_steer_yields(guard.steer_yields.clone())
            .at_step_start()
            .signals()
            .observing_dispatch();
        unsteered.observe_dispatch();
        assert_eq!(
            unsteered.steer_since_dispatch(),
            None,
            "a steer the step took asks nothing"
        );
    }

    /// A resumed step's start was written by an earlier run task, whose steers it took. This
    /// task's counter starts at zero, so a steer it counted before the resumed call was sent
    /// was never delivered, and a step entered again after an account move keeps the baseline
    /// its own start took.
    #[test]
    fn a_resumed_or_reentered_step_keeps_steers_its_start_did_not_take() {
        let (steers, watched) = tokio::sync::watch::channel(SteerYieldState::default());
        let fresh =
            || ToolOpenGuard::new(None, None).with_steer_yields(Some(SteerYields(watched.clone())));
        steers.send_modify(|state| state.record(SteerYield::PersonMessage));
        let resumed = fresh().at_resumed_step().signals().observing_dispatch();
        resumed.observe_dispatch();
        assert_eq!(
            resumed.steer_since_dispatch(),
            Some(SteerYield::PersonMessage)
        );
        let started = fresh().at_step_start();
        steers.send_modify(|state| state.record(SteerYield::PersonMessage));
        let reentered = fresh()
            .with_release_baseline(started.release_baseline())
            .signals()
            .observing_dispatch();
        reentered.observe_dispatch();
        assert_eq!(
            reentered.steer_since_dispatch(),
            Some(SteerYield::PersonMessage)
        );
    }
}

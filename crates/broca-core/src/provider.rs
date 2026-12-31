//! The model-step seam. The loop runs each step through this trait, so the
//! deterministic stub (offline loop proof) and the real direct-socket provider
//! client are two impls of one contract.
//!
//! A step yields a STREAM of normalized events: display deltas (forwarded to the
//! caller untouched) interleaved with the provider-ASSEMBLED control units (the
//! only thing the loop consumes). The stream ends after `Finished` or `Error`.

use std::collections::VecDeque;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use broca_protocol::{CallOptions, GenerationConfig, NormalizedEvent, StepId, ToolChoice};
use tokio::{sync::mpsc, time::Instant};
use tokio_util::sync::CancellationToken;

pub type LiveStepProgress = Arc<Mutex<Option<broca_protocol::provider::InFlightStep>>>;

/// A session writer's current position, sampled without reading its log.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct CacheEvidencePosition {
    pub tail_start: u64,
    pub next_seq: u64,
    pub history_version: u64,
    pub last_cut: Option<(u64, [u8; 32])>,
    pub synced: bool,
}

/// Identifies the local cache file and the authoritative writer position against which it is used.
#[derive(Clone)]
pub struct CacheEvidenceSource {
    pub file: std::path::PathBuf,
    pub lineage: String,
    pub incarnation: String,
    pub position: Arc<Mutex<CacheEvidencePosition>>,
}

/// What a session's history proves about accepted model sends on one account.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AcceptedSendEvidence {
    NotLoaded,
    At(u64),
    /// No accepted send was found before crossing the frozen cache policy's lifetime.
    NoneWithinWindow,
    /// The entire available ledger was searched without an accepted send.
    None,
}

impl AcceptedSendEvidence {
    pub fn loaded_at_ms(self) -> Option<Option<u64>> {
        match self {
            Self::NotLoaded => None,
            Self::At(sent) => Some(Some(sent)),
            Self::NoneWithinWindow | Self::None => Some(None),
        }
    }
}

/// Session-owned media rendering, installed when media is enabled at boot.
/// The booleans select tag rendering and commit the durable step boundary to aging,
/// respectively. That commit is not physical-send permission.
/// Estimates must not age a not-yet-final view.
/// The optional sink records source ordinals for the final emitted request, not size probes.
pub type MediaRequestRenderer = dyn Fn(
        &serde_json::Value,
        &CallOptions,
        bool,
        bool,
        Option<&mut broca_protocol::render_provenance::RenderProvenance>,
    ) -> Result<Vec<u8>, Box<broca_protocol::ProviderError>>
    + Send
    + Sync;

/// One in-request retry of a refused Claude step on a fallback target (see
/// [`Provider::credited_retry`]). The retry is the refused request with only these changes: the
/// target's model and an output cap that fits it, no `fallbacks`, the credit (when there is one)
/// as `fallback_credit_token`, the billing signature made again, and, for a continuation, the
/// refused answer's streamed blocks appended as the last message.
#[derive(Clone)]
pub struct CreditedRetry {
    /// The target's catalog model id, on the run's provider.
    pub model: String,
    /// The refused attempt's measured input (uncached, cache-read and cache-written tokens),
    /// which decides whether the request fits the target's window.
    pub input_tokens: u64,
    /// The refusal's credit, when Anthropic gave one. Without it the retry is still the refused
    /// request, but its prompt is billed as an ordinary send.
    pub credit: Option<broca_protocol::provider::FallbackCredit>,
    /// The refused answer's streamed blocks, to continue from.
    pub prefill: Option<Vec<broca_protocol::ContentBlock>>,
    /// Fold per-message effort markers into one top-level effort, for a target that doesn't
    /// take them. A folded retry carries no credit, because its body is no longer the refused
    /// one; the provider refuses it when the body has no markers to fold.
    pub folded: bool,
}

/// Per-call runtime state, kept out of the frozen request and rendering/cache domain.
pub struct StepRuntime {
    pub cancel: CancellationToken,
    pub deadline: Option<Instant>,
    pub seal: Option<crate::ShutdownSeal>,
    pub progress: Option<LiveStepProgress>,
    /// The ordinal the step's first attempt in this call is recorded with. Zero for an
    /// ordinary step; a live or resumed resend within the same step id starts after the
    /// largest durable attempt ordinal, so ordinals stay unique within the episode's step.
    pub first_attempt: u32,
    /// No production caller sets this hook today, so every model step runs without it. When
    /// present, it gates a physical send on the reservation's durable receipt.
    pub attempt_hook: Option<Arc<dyn crate::run::AttemptHook>>,
    /// Asked right before each provider attempt of this call, retries included. `None` asks
    /// nothing and sends as it always did.
    pub before_attempt: Option<Arc<dyn BeforeAttempt>>,
}

/// Decides whether a request may still leave the computer. What was allowed when the call
/// started may have changed by the time a retry is due.
#[async_trait]
pub trait BeforeAttempt: Send + Sync {
    /// `Err` ends the call with exactly that error: nothing is sent, nothing is retried, and no
    /// attempt is recorded for the request that was held back.
    /// `Ok` must still hold as it returns, since the request follows without another await.
    async fn check(&self) -> Result<(), broca_protocol::ProviderError>;

    /// Whether this request may wait out a network outage or retry a connection that could
    /// not be made. Returning `false` does not withhold the first send or disable ordinary
    /// attempt retries.
    fn allows_network_wait(&self) -> bool {
        true
    }

    /// Whether a provider may name a retry delay longer than the ordinary short backoff.
    fn allows_long_retry_wait(&self) -> bool {
        true
    }
}

/// Why ChatGPT's models endpoint couldn't be read ([`Provider::read_chatgpt_models`]): it was
/// unreachable, answered with an error, or may not be asked now. A caller may retry later.
#[derive(Debug, Clone, PartialEq)]
pub struct ModelsReadFailure {
    /// What went wrong, naming the endpoint and never the credential.
    pub message: String,
    /// How long the endpoint asked callers to wait (`Retry-After` on a 429), when it said.
    pub retry_after_secs: Option<u64>,
    /// The sign-in is missing or the endpoint rejected it (401 or 403): no earlier answer
    /// stands in, and the run waits for a usable sign-in.
    pub auth_rejected: bool,
    /// The error of the caller's check when that check held the read back, so nothing was sent.
    pub withheld: Option<Box<broca_protocol::ProviderError>>,
}

#[async_trait]
pub trait Provider: Send + Sync {
    /// Whether template text can be delivered at system authority at this boundary.
    /// `followed_by_user` accounts for other staged sends in the same request.
    fn turn_system_possible(
        &self,
        _preceding: Option<&broca_protocol::Message>,
        _followed_by_user: bool,
    ) -> bool {
        false
    }
    /// Pricing of edits on the route the next model call would use; unknown routes omit it.
    fn history_edit_cost(&self) -> Option<crate::compaction_provider::notice::HistoryEditCost> {
        None
    }

    /// Decide a known chain retirement before rendering, retaining its cause for the attempt.
    /// Transport retries do not call this step-boundary hook.
    fn prepare_chain_reset(&self) -> bool {
        false
    }

    fn supports_media_renderer(&self) -> bool {
        false
    }

    fn set_media_request_renderer(&self, _renderer: Arc<MediaRequestRenderer>) {}

    /// Defer media-bearing messages' tags until preparation has fixed their part locations.
    fn defer_media_tags(&self, _render_tags: bool) -> bool {
        false
    }

    /// Exclusively acquire any in-memory connection retained for this full session bind.
    fn bind_run_transport(&self, _session: &broca_protocol::BindIdentity) {}

    /// The session's runtime-only slot for the latest canonical provider request shape.
    fn set_request_shapes(&self, _shapes: Option<&crate::request_shape::RequestShapes>) {}

    /// Render without applying the pending plan refresh. The transport can send that body
    /// unchanged if the refresh stays pending.
    async fn draft_request_shape(
        &self,
        _opts: &Arc<CallOptions>,
    ) -> Option<crate::request_shape::DraftedShape> {
        None
    }

    /// Supply the private restart cache path and the session writer's current position.
    fn set_cache_evidence_source(&self, _source: Option<CacheEvidenceSource>) {}

    /// The applied Magic Context compaction view version is diagnostic, not rendered input.
    fn set_cache_evidence_view(&self, _view: Option<u64>) {}
    fn annotate_cache_evidence(&self, _attempt: &mut broca_protocol::ModelAttempt) {}
    fn cache_attempt_recorded(&self, _locator: Option<String>) {}

    /// Restore accepted-send evidence read from a bounded session-store tail. Other accounts
    /// remain unloaded until their own history is read.
    fn seed_accepted_send(&self, _account: &str, _evidence: AcceptedSendEvidence) {}

    fn accepted_send_evidence(&self, account: &str) -> AcceptedSendEvidence {
        self.last_accepted_at_ms(account)
            .map_or(AcceptedSendEvidence::NotLoaded, AcceptedSendEvidence::At)
    }

    /// Latest 2xx model-attempt send for this account in the bound session. Refusals do
    /// not refresh this clock, even though cache diagnostics compare against the latest
    /// attempt regardless of whether the provider accepted it.
    fn last_accepted_at_ms(&self, _account: &str) -> Option<u64> {
        None
    }

    /// Pin the freshly resolved credential record version before acquiring run transport.
    fn set_credential_revision(&self, _revision: u64) {}

    async fn step_with_runtime(
        &self,
        step_id: StepId,
        opts: Arc<CallOptions>,
        runtime: StepRuntime,
    ) -> mpsc::Receiver<NormalizedEvent> {
        match runtime.seal {
            Some(seal) => {
                self.step_with_shutdown_seal(step_id, opts, runtime.cancel, runtime.deadline, seal)
                    .await
            }
            None => {
                self.step_with_shared_cancel(step_id, opts, runtime.cancel, runtime.deadline)
                    .await
            }
        }
    }
    /// Retire network state on cancellation, graceful stop, task abort or another abnormal exit.
    /// The loop calls this even if a caller retains the provider for a later run.
    fn close_run_transport(&self) {}

    /// Release transport after durable completion or a provider-held tool pause.
    /// A backend retaining response-continuation state must verify that the next request
    /// extends its last completed response with matching request properties before reuse.
    /// Other exits still close the transport.
    fn complete_run_transport(&self) {
        self.close_run_transport();
    }

    /// Whether a strict schema compiler refusal permits this run's one non-strict resend.
    fn structured_output_grammar_rejection(&self, _error: &broca_protocol::ProviderError) -> bool {
        false
    }

    /// Whether the model provider binds signed reasoning to the bytes before it, rejecting a
    /// request in which those bytes changed (Anthropic's thinking signatures). A compaction
    /// view that changes them is deferred or applied with the companion strip of that
    /// reasoning. The default, false, is a provider that echoes reasoning without such a bind.
    fn reasoning_is_prefix_bound(&self) -> bool {
        false
    }

    /// Whether this provider's assistant messages are announced block by block in stored order
    /// (llm-runner's `block_order`): the run loop then announces every block of each message
    /// before its deltas, and holds a block's deltas until every earlier block is announced. The
    /// default, false, streams a provider's deltas as they come, with no announcements.
    fn announces_block_order(&self) -> bool {
        false
    }

    /// Apply only after the downgrade record is durable. Subsequent renders and steps must
    /// use this decision; a resumed provider is reconstructed from replay's updated config.
    fn downgrade_structured_output(&self) {}

    /// Runtime break-glass policy for the ChatGPT socket. Evaluated per attempt, off the
    /// rendering/cache domain; providers for other families ignore it.
    fn set_chatgpt_https_policy(&self, _policy: Arc<dyn Fn() -> bool + Send + Sync>) {}

    /// The model a step the source model refuses is re-sent to, when this episode froze a
    /// client-side refusal fallback at admission. `None`, the default, means the run is not
    /// eligible and a refusal commits as the step's answer.
    fn refusal_fallback_model(&self) -> Option<broca_protocol::request::ModelHandle> {
        None
    }

    /// The fallback model's context window, when [`Self::refusal_fallback_model`] is `Some` and
    /// the catalog knew it at admission.
    fn refusal_fallback_context_limit(&self) -> Option<u64> {
        None
    }

    /// Send the following steps, renders and warms to `route`'s model. Only the request this
    /// provider renders changes: the recorded render config, its renderer version and the
    /// frozen-config blob always describe the episode's own (source) model. A provider without
    /// a refusal fallback ignores it.
    fn set_step_route(&self, _route: crate::refusal_fallback::StepRoute) {}

    /// The `client`-mode fallback plan this episode froze at admission, or `None` when it froze
    /// none: a refusal then never starts an in-request retry or a round of its own.
    fn refusal_fallback_plan(&self) -> Option<crate::refusal_fallback::ClientPlan> {
        None
    }

    /// Which of the plan's targets a fallback-routed step goes to. `None` sends it to the
    /// single fallback the episode froze, if any. A provider without a plan ignores it.
    fn set_fallback_target(&self, _model: Option<&str>) {}

    /// The cache lifetime the last request this provider sent asked for, in milliseconds: the
    /// longest its cache markers name, or the five-minute default when it placed none. `None`,
    /// the default, when the provider didn't keep the request to read it from.
    fn sent_cache_ttl_ms(&self) -> Option<u64> {
        None
    }

    /// Whether [`Self::credited_retry`] would send `retry` for step `step_id`: the provider kept
    /// the step's request and the target can take it. Asked before the step's refusal is made
    /// durable, so a refusal no retry follows is recorded as the step's answer alone. The
    /// default, false, is a provider that keeps no request.
    fn credited_retry_ready(&self, _step_id: StepId, _retry: &CreditedRetry) -> bool {
        false
    }

    /// Retry step `step_id`'s refused request on a fallback target: the exact request the step
    /// was refused on, re-addressed as [`CreditedRetry`] describes. Its events stream as a
    /// step's do. `None`, the default, when this provider kept no request for the step, the
    /// target isn't in the plan, or the request can't be sent there (it doesn't fit the
    /// target's window or output budget, or its effort markers don't suit the target).
    async fn credited_retry(
        &self,
        _step_id: StepId,
        _opts: Arc<CallOptions>,
        _retry: CreditedRetry,
        _runtime: StepRuntime,
    ) -> Option<mpsc::Receiver<NormalizedEvent>> {
        None
    }

    /// Run ONE model step for `opts`. The returned receiver streams normalized
    /// events until the provider's terminal `Finished`/`Error`.
    async fn step(&self, step_id: StepId, opts: &CallOptions) -> mpsc::Receiver<NormalizedEvent>;

    /// Run one model step with caller-owned cancellation and an optional absolute watchdog
    /// deadline. Transport-backed providers use the deadline to avoid parking a rate-limit retry
    /// past the point where the caller will cancel it. The default preserves compatibility for
    /// providers that complete synchronously or only stream in-process events.
    async fn step_with_cancel(
        &self,
        step_id: StepId,
        opts: &CallOptions,
        _cancel: CancellationToken,
        _deadline: Option<Instant>,
    ) -> mpsc::Receiver<NormalizedEvent> {
        self.step(step_id, opts).await
    }

    /// Run one step from an immutable request snapshot. The default preserves the
    /// borrowed API for in-process providers; transport providers can retain the
    /// shared snapshot until blocking request rendering finishes.
    async fn step_with_shared_cancel(
        &self,
        step_id: StepId,
        opts: Arc<CallOptions>,
        cancel: CancellationToken,
        deadline: Option<Instant>,
    ) -> mpsc::Receiver<NormalizedEvent> {
        self.step_with_cancel(step_id, &opts, cancel, deadline)
            .await
    }

    /// Run one step that the module's shutdown seal can stop through `seal`, a signal that is
    /// NOT the caller's cancel. A provider that honors it registers each HTTP attempt with the
    /// seal, and when the seal trips mid-attempt it hands that attempt's record to the seal
    /// instead of sending it on the stream, then keeps its stream open and silent until the run
    /// task is dropped. The default ignores the seal, which leaves the seal nothing to record.
    async fn step_with_shutdown_seal(
        &self,
        step_id: StepId,
        opts: Arc<CallOptions>,
        cancel: CancellationToken,
        deadline: Option<Instant>,
        _seal: crate::ShutdownSeal,
    ) -> mpsc::Receiver<NormalizedEvent> {
        self.step_with_shared_cancel(step_id, opts, cancel, deadline)
            .await
    }

    /// Render `opts` to the EXACT, DETERMINISTIC request bytes this provider would
    /// send. This is the cache/resume hash domain — the loop hashes THESE bytes,
    /// and a real provider MUST use the same function to build its live request, so
    /// the hash can never drift from what's actually sent. The default is the
    /// shared canonical renderer; a provider with a bespoke wire shape overrides it
    /// (and MUST stay deterministic + bump its renderer version on any change).
    fn render_request(&self, opts: &CallOptions) -> Vec<u8> {
        crate::render::canonical_request_bytes(opts)
    }

    /// Fallible rendering for requests whose captured objects must be read before sizing.
    fn try_render_request(
        &self,
        opts: &CallOptions,
    ) -> Result<Vec<u8>, Box<broca_protocol::ProviderError>> {
        Ok(self.render_request(opts))
    }

    /// About how many bytes `try_render_request` gives for `opts`, for a size estimate. A
    /// provider that can count its request without writing it overrides this, so an estimate
    /// doesn't render the request a second time. Exact for every request whose bytes are its
    /// canonical form; a body written in another key order or number spelling may differ by
    /// those few bytes, which no estimate can see.
    fn request_len(&self, opts: &CallOptions) -> Result<usize, Box<broca_protocol::ProviderError>> {
        self.try_render_request(opts).map(|bytes| bytes.len())
    }

    /// With a captured-media renderer, measure text bytes and the tokens of the media it emitted.
    /// Otherwise callers use their original text-only size estimate.
    fn media_input_tokens(
        &self,
        _opts: &CallOptions,
    ) -> Option<Result<u64, Box<broca_protocol::ProviderError>>> {
        None
    }

    fn spend_input_tokens(
        &self,
        opts: &CallOptions,
    ) -> Result<u64, Box<broca_protocol::ProviderError>> {
        self.media_input_tokens(opts).unwrap_or_else(|| {
            self.try_render_request(opts)
                .map(|bytes| bytes.len() as u64 / 4)
        })
    }

    /// This provider's renderer version (recorded in `run_config`; a change busts
    /// resume). Defaults to the shared canonical renderer's version.
    fn renderer_version(&self) -> u32 {
        crate::render::CANONICAL_RENDERER_VERSION
    }

    /// Whether this provider still renders the exact request bytes of a run that recorded
    /// `recorded` as its renderer version. A resume checks this instead of plain equality, so
    /// a deploy that bumped the version for a change gated on a frozen flag (absent from older
    /// recorded configs) does not refuse runs whose bytes it still reproduces. The default
    /// accepts only the provider's own version; a provider that accepts more must prove each
    /// extra version with a byte-equality test over pinned old configs and prompts.
    fn reproduces_renderer_version(&self, recorded: u32) -> bool {
        recorded == self.renderer_version()
    }

    /// The frozen render config blob this provider would have recorded had the run been
    /// admitted at `renderer_version`, a version for which [`Self::reproduces_renderer_version`]
    /// is true. A resume compares this, not [`Self::render_config_blob`], with the recorded
    /// blob, so a blob that carries the renderer version inside it can name the recorded one.
    /// Nothing else may differ from `render_config_blob`. The default is `render_config_blob`
    /// unchanged, which is right for any provider whose blob does not carry the version.
    fn render_config_blob_for_version(&self, _renderer_version: u32) -> serde_json::Value {
        self.render_config_blob()
    }

    /// This provider's frozen render config, serialized to an OPAQUE blob for the
    /// session's log. The loop stores it verbatim and never interprets it; on resume the
    /// provider is reconstructed FROM this blob so it renders byte-identical bytes.
    /// Providers with no configurable render state use a non-null stateless marker.
    /// The blob only needs to round-trip losslessly; it is NOT the cache-hash domain
    /// (that is the rendered request bytes).
    fn render_config_blob(&self) -> serde_json::Value {
        serde_json::json!({ "render_config": "stateless" })
    }

    /// Resolve a fresh run's temperature before its generation settings are recorded.
    /// Resumes use the recorded value and must not call this admission hook again.
    fn admit_temperature(&self, requested: Option<f64>) -> Option<f64> {
        TemperaturePolicy::default().apply(requested)
    }

    /// Return a permanent configuration error when a fresh episode cannot be rendered with the
    /// provider state selected during resolution. The run loop calls this only before writing a
    /// new `RunStarted`; resumes keep using their previously admitted frozen configuration.
    fn fresh_admission_config_error(
        &self,
        _generation: &GenerationConfig,
        _tool_choice: &ToolChoice,
    ) -> Option<String> {
        None
    }

    /// Whether this provider sends a `ProviderControl::AttemptFinished` for every attempt,
    /// INCLUDING the in-flight one when its step is cancelled, and then closes its stream
    /// promptly. When true, the loop keeps reading a cancelled step's stream for a short grace
    /// period so that last attempt record reaches the session's log before the run's terminal. When
    /// false (the default, for in-process providers that may hold their stream open after a
    /// cancel), the loop stops reading at once, exactly as before attempt records existed.
    fn reports_attempt_evidence(&self) -> bool {
        false
    }
    /// Runtime-only evidence for the terminal auth failure of this step. Implementations
    /// clear it at each step start; it is never a wire or durable record member.
    fn definite_auth_failure(&self, _step_id: StepId) -> bool {
        false
    }

    /// The output-token cap this provider's requests carry and the smallest cap it may be
    /// lowered to, when the run's frozen config controls a cap the request sends. The run loop
    /// lowers a step's cap (through `StepContext::max_output_tokens`) when the estimated input
    /// plus the cap would pass the run's context limit. `None`, the default, means the request
    /// carries no cap the loop can lower (an in-process provider, or a backend whose body omits
    /// the field), so no step's cap is ever changed.
    fn output_limits(&self) -> Option<crate::output_reservation::OutputLimits> {
        None
    }

    /// Re-send `base`, an exact request body this provider rendered earlier, shaped so the
    /// provider generates nothing and only reads (and so keeps) the cached prefix. One attempt,
    /// never retried. The default cannot warm and sends nothing.
    async fn warm(&self, _base: &[u8]) -> Result<crate::WarmSent, crate::WarmFailure> {
        Err(crate::WarmFailure::Unsupported(
            "this provider cannot warm a prompt cache".into(),
        ))
    }

    /// What ChatGPT's models endpoint answers this provider's sign-in, read with the run's own
    /// credential and address (persistent reasoning freezes the texts it serves); `credential`
    /// is the sign-in's resolved credential id, which answers are cached under. `None` for a
    /// provider that isn't a ChatGPT sign-in; the default reads nothing.
    async fn read_chatgpt_models(
        &self,
        _credential: &str,
    ) -> Option<Result<serde_json::Value, ModelsReadFailure>> {
        None
    }

    /// A billing-aware warm must reserve every physical send. Providers without that seam
    /// refuse before sending; legacy callers continue through `warm` without a hook.
    async fn warm_with_hook(
        &self,
        base: &[u8],
        hook: Option<Arc<dyn crate::run::AttemptHook>>,
    ) -> Result<crate::WarmSent, crate::WarmFailure> {
        if hook.is_some() {
            return Err(crate::WarmFailure::Unsupported(
                "this provider cannot journal cache warm attempts".into(),
            ));
        }
        self.warm(base).await
    }
}

/// Catalog facts used only while admitting a new run, never while rendering a recorded one.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct TemperaturePolicy {
    pub supported: Option<bool>,
    pub min: Option<f64>,
    pub max: Option<f64>,
}

impl TemperaturePolicy {
    pub fn apply(self, requested: Option<f64>) -> Option<f64> {
        if self.supported == Some(false) {
            return None;
        }
        let (min, max) = match (self.min, self.max) {
            (Some(min), Some(max)) if min.is_finite() && max.is_finite() && min <= max => {
                (min, max)
            }
            _ => (0.0, 1.0),
        };
        requested.map(|value| value.clamp(min, max))
    }
}

/// A boxed provider is itself a provider — it forwards every method to the inner
/// value. This lets a caller that chooses a provider at runtime (e.g. a factory that
/// returns `Box<dyn Provider>` for a catalog-resolved wire family) drive the generic
/// `run_loop` directly, without the loop needing to know the concrete type.
#[async_trait]
impl Provider for Box<dyn Provider> {
    fn turn_system_possible(
        &self,
        preceding: Option<&broca_protocol::Message>,
        followed_by_user: bool,
    ) -> bool {
        (**self).turn_system_possible(preceding, followed_by_user)
    }
    fn history_edit_cost(&self) -> Option<crate::compaction_provider::notice::HistoryEditCost> {
        (**self).history_edit_cost()
    }

    fn prepare_chain_reset(&self) -> bool {
        (**self).prepare_chain_reset()
    }

    fn supports_media_renderer(&self) -> bool {
        (**self).supports_media_renderer()
    }

    fn set_media_request_renderer(&self, renderer: Arc<MediaRequestRenderer>) {
        (**self).set_media_request_renderer(renderer);
    }

    fn defer_media_tags(&self, render_tags: bool) -> bool {
        (**self).defer_media_tags(render_tags)
    }

    fn bind_run_transport(&self, session: &broca_protocol::BindIdentity) {
        (**self).bind_run_transport(session);
    }

    fn set_request_shapes(&self, shapes: Option<&crate::request_shape::RequestShapes>) {
        (**self).set_request_shapes(shapes);
    }

    async fn draft_request_shape(
        &self,
        opts: &Arc<CallOptions>,
    ) -> Option<crate::request_shape::DraftedShape> {
        (**self).draft_request_shape(opts).await
    }

    fn set_cache_evidence_source(&self, source: Option<CacheEvidenceSource>) {
        (**self).set_cache_evidence_source(source)
    }

    fn set_cache_evidence_view(&self, view: Option<u64>) {
        (**self).set_cache_evidence_view(view)
    }
    fn annotate_cache_evidence(&self, attempt: &mut broca_protocol::ModelAttempt) {
        (**self).annotate_cache_evidence(attempt)
    }
    fn cache_attempt_recorded(&self, locator: Option<String>) {
        (**self).cache_attempt_recorded(locator)
    }

    fn seed_accepted_send(&self, account: &str, evidence: AcceptedSendEvidence) {
        (**self).seed_accepted_send(account, evidence)
    }

    fn accepted_send_evidence(&self, account: &str) -> AcceptedSendEvidence {
        (**self).accepted_send_evidence(account)
    }

    fn last_accepted_at_ms(&self, account: &str) -> Option<u64> {
        (**self).last_accepted_at_ms(account)
    }

    fn set_credential_revision(&self, revision: u64) {
        (**self).set_credential_revision(revision);
    }

    async fn step_with_runtime(
        &self,
        step_id: StepId,
        opts: Arc<CallOptions>,
        runtime: StepRuntime,
    ) -> mpsc::Receiver<NormalizedEvent> {
        (**self).step_with_runtime(step_id, opts, runtime).await
    }
    fn close_run_transport(&self) {
        (**self).close_run_transport();
    }

    fn complete_run_transport(&self) {
        (**self).complete_run_transport();
    }

    fn structured_output_grammar_rejection(&self, error: &broca_protocol::ProviderError) -> bool {
        (**self).structured_output_grammar_rejection(error)
    }

    fn reasoning_is_prefix_bound(&self) -> bool {
        (**self).reasoning_is_prefix_bound()
    }

    fn announces_block_order(&self) -> bool {
        (**self).announces_block_order()
    }

    fn downgrade_structured_output(&self) {
        (**self).downgrade_structured_output();
    }

    fn set_chatgpt_https_policy(&self, policy: Arc<dyn Fn() -> bool + Send + Sync>) {
        (**self).set_chatgpt_https_policy(policy);
    }

    fn refusal_fallback_model(&self) -> Option<broca_protocol::request::ModelHandle> {
        (**self).refusal_fallback_model()
    }

    fn refusal_fallback_context_limit(&self) -> Option<u64> {
        (**self).refusal_fallback_context_limit()
    }

    fn set_step_route(&self, route: crate::refusal_fallback::StepRoute) {
        (**self).set_step_route(route);
    }

    fn refusal_fallback_plan(&self) -> Option<crate::refusal_fallback::ClientPlan> {
        (**self).refusal_fallback_plan()
    }

    fn set_fallback_target(&self, model: Option<&str>) {
        (**self).set_fallback_target(model);
    }

    fn credited_retry_ready(&self, step_id: StepId, retry: &CreditedRetry) -> bool {
        (**self).credited_retry_ready(step_id, retry)
    }

    fn sent_cache_ttl_ms(&self) -> Option<u64> {
        (**self).sent_cache_ttl_ms()
    }

    async fn credited_retry(
        &self,
        step_id: StepId,
        opts: Arc<CallOptions>,
        retry: CreditedRetry,
        runtime: StepRuntime,
    ) -> Option<mpsc::Receiver<NormalizedEvent>> {
        (**self).credited_retry(step_id, opts, retry, runtime).await
    }

    async fn step(&self, step_id: StepId, opts: &CallOptions) -> mpsc::Receiver<NormalizedEvent> {
        (**self).step(step_id, opts).await
    }

    async fn step_with_cancel(
        &self,
        step_id: StepId,
        opts: &CallOptions,
        cancel: CancellationToken,
        deadline: Option<Instant>,
    ) -> mpsc::Receiver<NormalizedEvent> {
        (**self)
            .step_with_cancel(step_id, opts, cancel, deadline)
            .await
    }

    async fn step_with_shared_cancel(
        &self,
        step_id: StepId,
        opts: Arc<CallOptions>,
        cancel: CancellationToken,
        deadline: Option<Instant>,
    ) -> mpsc::Receiver<NormalizedEvent> {
        (**self)
            .step_with_shared_cancel(step_id, opts, cancel, deadline)
            .await
    }

    async fn step_with_shutdown_seal(
        &self,
        step_id: StepId,
        opts: Arc<CallOptions>,
        cancel: CancellationToken,
        deadline: Option<Instant>,
        seal: crate::ShutdownSeal,
    ) -> mpsc::Receiver<NormalizedEvent> {
        (**self)
            .step_with_shutdown_seal(step_id, opts, cancel, deadline, seal)
            .await
    }

    fn render_request(&self, opts: &CallOptions) -> Vec<u8> {
        (**self).render_request(opts)
    }

    fn try_render_request(
        &self,
        opts: &CallOptions,
    ) -> Result<Vec<u8>, Box<broca_protocol::ProviderError>> {
        (**self).try_render_request(opts)
    }

    fn request_len(&self, opts: &CallOptions) -> Result<usize, Box<broca_protocol::ProviderError>> {
        (**self).request_len(opts)
    }

    fn media_input_tokens(
        &self,
        opts: &CallOptions,
    ) -> Option<Result<u64, Box<broca_protocol::ProviderError>>> {
        (**self).media_input_tokens(opts)
    }

    fn output_limits(&self) -> Option<crate::output_reservation::OutputLimits> {
        (**self).output_limits()
    }

    fn renderer_version(&self) -> u32 {
        (**self).renderer_version()
    }

    fn reproduces_renderer_version(&self, recorded: u32) -> bool {
        (**self).reproduces_renderer_version(recorded)
    }

    fn render_config_blob_for_version(&self, renderer_version: u32) -> serde_json::Value {
        (**self).render_config_blob_for_version(renderer_version)
    }

    fn render_config_blob(&self) -> serde_json::Value {
        (**self).render_config_blob()
    }

    fn fresh_admission_config_error(
        &self,
        generation: &GenerationConfig,
        tool_choice: &ToolChoice,
    ) -> Option<String> {
        (**self).fresh_admission_config_error(generation, tool_choice)
    }

    fn admit_temperature(&self, requested: Option<f64>) -> Option<f64> {
        (**self).admit_temperature(requested)
    }

    fn reports_attempt_evidence(&self) -> bool {
        (**self).reports_attempt_evidence()
    }
    fn definite_auth_failure(&self, step_id: StepId) -> bool {
        (**self).definite_auth_failure(step_id)
    }

    async fn warm(&self, base: &[u8]) -> Result<crate::WarmSent, crate::WarmFailure> {
        (**self).warm(base).await
    }

    async fn read_chatgpt_models(
        &self,
        credential: &str,
    ) -> Option<Result<serde_json::Value, ModelsReadFailure>> {
        (**self).read_chatgpt_models(credential).await
    }

    async fn warm_with_hook(
        &self,
        base: &[u8],
        hook: Option<Arc<dyn crate::run::AttemptHook>>,
    ) -> Result<crate::WarmSent, crate::WarmFailure> {
        (**self).warm_with_hook(base, hook).await
    }
}

/// A deterministic provider that replays a scripted event sequence per step
/// (offline loop proof). Scripts are consumed in order; a step past the last
/// script yields an empty stream (a protocol violation the loop surfaces).
#[derive(Clone)]
pub struct StubProvider {
    scripts: Arc<Mutex<VecDeque<Vec<NormalizedEvent>>>>,
    calls: Arc<Mutex<Vec<CallOptions>>>,
    refusal_fallback: Option<(broca_protocol::request::ModelHandle, Option<u64>)>,
    route: Arc<Mutex<crate::refusal_fallback::StepRoute>>,
    routes: Arc<Mutex<Vec<crate::refusal_fallback::StepRoute>>>,
    render_config: Option<serde_json::Value>,
    prefix_bound_reasoning: bool,
}

impl StubProvider {
    /// Record `config` as the frozen render config, in place of the stateless marker, so a run
    /// frozen with it can be resumed on this provider.
    pub fn with_render_config(mut self, config: serde_json::Value) -> Self {
        self.render_config = Some(config);
        self
    }

    /// Act as a provider whose reasoning is bound to what precedes it, when `bound`
    /// ([`Provider::reasoning_is_prefix_bound`]).
    pub fn with_prefix_bound_reasoning(mut self, bound: bool) -> Self {
        self.prefix_bound_reasoning = bound;
        self
    }

    /// Act as an episode that froze `model` (with `context_limit`) as its refusal fallback.
    pub fn with_refusal_fallback(
        mut self,
        model: broca_protocol::request::ModelHandle,
        context_limit: Option<u64>,
    ) -> Self {
        self.refusal_fallback = Some((model, context_limit));
        self
    }

    /// Provider call options in invocation order.
    pub fn calls(&self) -> Vec<CallOptions> {
        self.calls.lock().unwrap().clone()
    }

    /// `scripts[i]` is the event sequence the provider streams for step i.
    pub fn new(scripts: Vec<Vec<NormalizedEvent>>) -> Self {
        Self {
            scripts: Arc::new(Mutex::new(scripts.into())),
            calls: Arc::new(Mutex::new(Vec::new())),
            refusal_fallback: None,
            route: Arc::new(Mutex::new(crate::refusal_fallback::StepRoute::Source)),
            routes: Arc::new(Mutex::new(Vec::new())),
            render_config: None,
            prefix_bound_reasoning: false,
        }
    }
}

#[async_trait]
impl Provider for StubProvider {
    fn render_config_blob(&self) -> serde_json::Value {
        self.render_config
            .clone()
            .unwrap_or_else(|| serde_json::json!({ "render_config": "stateless" }))
    }

    fn reasoning_is_prefix_bound(&self) -> bool {
        self.prefix_bound_reasoning
    }

    fn refusal_fallback_model(&self) -> Option<broca_protocol::request::ModelHandle> {
        self.refusal_fallback
            .as_ref()
            .map(|(model, _)| model.clone())
    }

    fn refusal_fallback_context_limit(&self) -> Option<u64> {
        self.refusal_fallback.as_ref().and_then(|(_, limit)| *limit)
    }

    fn set_step_route(&self, route: crate::refusal_fallback::StepRoute) {
        *self.route.lock().unwrap() = route;
    }

    async fn step(&self, _step_id: StepId, opts: &CallOptions) -> mpsc::Receiver<NormalizedEvent> {
        self.calls.lock().unwrap().push(opts.clone());
        let route = *self.route.lock().unwrap();
        self.routes.lock().unwrap().push(route);
        let script = self.scripts.lock().unwrap().pop_front().unwrap_or_default();
        let (tx, rx) = mpsc::channel(64);
        tokio::spawn(async move {
            for ev in script {
                if tx.send(ev).await.is_err() {
                    break;
                }
            }
        });
        rx
    }
}

/// How long a cancelled step's stream is read for its last attempt record. The transport sends
/// that record and closes the stream without any network wait, so this bound is only reached
/// if the provider task is starved; the record is then lost rather than the cancel delayed.
pub const CANCELLED_STEP_ATTEMPT_DRAIN: std::time::Duration = std::time::Duration::from_secs(5);

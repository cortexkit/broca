//! `LiveAnthropicProvider` — a convenience builder for an Anthropic live provider
//! (feature `live`), wrapping the generic transport with a caller-supplied token.

use std::sync::Arc;

use async_trait::async_trait;
use broca_core::provider::Provider;
use broca_protocol::{CallOptions, GenerationConfig, NormalizedEvent, StepId, ToolChoice};
use serde_json::Value;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use crate::families::{anthropic_frozen_config, AnthropicMessages};
use crate::transport::LiveProvider;
use crate::wire::AuthHandle;

/// A live Anthropic provider — a thin wrapper over `LiveProvider<AnthropicMessages>`
/// with Anthropic-specific construction (OAuth token, max-tokens builder).
pub struct LiveAnthropicProvider {
    inner: LiveProvider<AnthropicMessages>,
}

impl LiveAnthropicProvider {
    pub fn with_max_tokens(mut self, max: u32) -> Self {
        Arc::get_mut(&mut self.inner.frozen)
            .expect("a newly constructed provider has an exclusive frozen config")
            .max_output_tokens = max;
        self
    }

    pub fn new(model_id: impl Into<String>, token: impl Into<String>) -> Self {
        let inner = LiveProvider::new(
            AnthropicMessages,
            anthropic_frozen_config(model_id),
            AuthHandle::Bearer(token.into()),
        );
        Self { inner }
    }
}

#[async_trait]
impl Provider for LiveAnthropicProvider {
    fn turn_system_possible(
        &self,
        preceding: Option<&broca_protocol::Message>,
        followed_by_user: bool,
    ) -> bool {
        self.inner.turn_system_possible(preceding, followed_by_user)
    }
    fn history_edit_cost(
        &self,
    ) -> Option<broca_core::compaction_provider::notice::HistoryEditCost> {
        self.inner.history_edit_cost()
    }

    fn prepare_chain_reset(&self) -> bool {
        self.inner.prepare_chain_reset()
    }

    fn supports_media_renderer(&self) -> bool {
        self.inner.supports_media_renderer()
    }

    fn set_request_shapes(&self, shapes: Option<&broca_core::request_shape::RequestShapes>) {
        self.inner.set_request_shapes(shapes);
    }

    async fn draft_request_shape(
        &self,
        opts: &Arc<CallOptions>,
    ) -> Option<broca_core::request_shape::DraftedShape> {
        self.inner.draft_request_shape(opts).await
    }

    fn set_media_request_renderer(
        &self,
        renderer: Arc<broca_core::provider::MediaRequestRenderer>,
    ) {
        self.inner.set_media_request_renderer(renderer);
    }

    fn defer_media_tags(&self, render_tags: bool) -> bool {
        self.inner.defer_media_tags(render_tags)
    }
    fn reasoning_is_prefix_bound(&self) -> bool {
        self.inner.reasoning_is_prefix_bound()
    }

    fn announces_block_order(&self) -> bool {
        self.inner.announces_block_order()
    }

    fn structured_output_grammar_rejection(&self, error: &broca_protocol::ProviderError) -> bool {
        self.inner.structured_output_grammar_rejection(error)
    }

    fn downgrade_structured_output(&self) {
        self.inner.downgrade_structured_output();
    }

    fn refusal_fallback_model(&self) -> Option<broca_protocol::request::ModelHandle> {
        self.inner.refusal_fallback_model()
    }

    fn refusal_fallback_context_limit(&self) -> Option<u64> {
        self.inner.refusal_fallback_context_limit()
    }

    fn set_step_route(&self, route: broca_core::refusal_fallback::StepRoute) {
        self.inner.set_step_route(route);
    }
    fn refusal_fallback_plan(&self) -> Option<broca_core::refusal_fallback::ClientPlan> {
        self.inner.refusal_fallback_plan()
    }
    fn set_fallback_target(&self, model: Option<&str>) {
        self.inner.set_fallback_target(model);
    }
    fn sent_cache_ttl_ms(&self) -> Option<u64> {
        self.inner.sent_cache_ttl_ms()
    }
    fn credited_retry_ready(
        &self,
        step_id: StepId,
        retry: &broca_core::provider::CreditedRetry,
    ) -> bool {
        self.inner.credited_retry_ready(step_id, retry)
    }
    async fn credited_retry(
        &self,
        step_id: StepId,
        opts: Arc<CallOptions>,
        retry: broca_core::provider::CreditedRetry,
        runtime: broca_core::provider::StepRuntime,
    ) -> Option<tokio::sync::mpsc::Receiver<broca_protocol::NormalizedEvent>> {
        self.inner
            .credited_retry(step_id, opts, retry, runtime)
            .await
    }
    async fn step_with_runtime(
        &self,
        step_id: StepId,
        opts: Arc<CallOptions>,
        runtime: broca_core::provider::StepRuntime,
    ) -> mpsc::Receiver<NormalizedEvent> {
        self.inner.step_with_runtime(step_id, opts, runtime).await
    }
    async fn step(&self, step_id: StepId, opts: &CallOptions) -> mpsc::Receiver<NormalizedEvent> {
        self.inner.step(step_id, opts).await
    }

    async fn step_with_cancel(
        &self,
        step_id: StepId,
        opts: &CallOptions,
        cancel: CancellationToken,
        deadline: Option<tokio::time::Instant>,
    ) -> mpsc::Receiver<NormalizedEvent> {
        self.inner
            .step_with_cancel(step_id, opts, cancel, deadline)
            .await
    }

    async fn step_with_shared_cancel(
        &self,
        step_id: StepId,
        opts: Arc<CallOptions>,
        cancel: CancellationToken,
        deadline: Option<tokio::time::Instant>,
    ) -> mpsc::Receiver<NormalizedEvent> {
        self.inner
            .step_with_shared_cancel(step_id, opts, cancel, deadline)
            .await
    }

    // Forwarded like reports_attempt_evidence, which this wrapper already forwards: the trait
    // default IGNORES the seal, so a wrapper that doesn't forward it silently loses the
    // sealed_in_flight record while still claiming to report attempt evidence. Only tests
    // construct this wrapper today; the forward keeps it from diverging if that changes.
    async fn step_with_shutdown_seal(
        &self,
        step_id: StepId,
        opts: Arc<CallOptions>,
        cancel: CancellationToken,
        deadline: Option<tokio::time::Instant>,
        seal: broca_core::ShutdownSeal,
    ) -> mpsc::Receiver<NormalizedEvent> {
        self.inner
            .step_with_shutdown_seal(step_id, opts, cancel, deadline, seal)
            .await
    }

    fn render_request(&self, opts: &CallOptions) -> Vec<u8> {
        self.inner.render_request(opts)
    }

    fn try_render_request(
        &self,
        opts: &CallOptions,
    ) -> Result<Vec<u8>, Box<broca_protocol::ProviderError>> {
        self.inner.try_render_request(opts)
    }

    fn request_len(&self, opts: &CallOptions) -> Result<usize, Box<broca_protocol::ProviderError>> {
        self.inner.request_len(opts)
    }

    fn media_input_tokens(
        &self,
        opts: &CallOptions,
    ) -> Option<Result<u64, Box<broca_protocol::ProviderError>>> {
        self.inner.media_input_tokens(opts)
    }

    fn output_limits(&self) -> Option<broca_core::output_reservation::OutputLimits> {
        self.inner.output_limits()
    }

    fn renderer_version(&self) -> u32 {
        self.inner.renderer_version()
    }

    fn reproduces_renderer_version(&self, recorded: u32) -> bool {
        self.inner.reproduces_renderer_version(recorded)
    }

    fn render_config_blob_for_version(&self, renderer_version: u32) -> Value {
        self.inner.render_config_blob_for_version(renderer_version)
    }

    fn render_config_blob(&self) -> Value {
        self.inner.render_config_blob()
    }

    fn fresh_admission_config_error(
        &self,
        generation: &GenerationConfig,
        tool_choice: &ToolChoice,
    ) -> Option<String> {
        self.inner
            .fresh_admission_config_error(generation, tool_choice)
    }

    fn admit_temperature(&self, requested: Option<f64>) -> Option<f64> {
        self.inner.admit_temperature(requested)
    }

    fn reports_attempt_evidence(&self) -> bool {
        self.inner.reports_attempt_evidence()
    }
    fn definite_auth_failure(&self, step_id: StepId) -> bool {
        self.inner.definite_auth_failure(step_id)
    }
}

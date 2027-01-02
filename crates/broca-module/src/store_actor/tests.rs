use std::sync::Arc;

use async_trait::async_trait;
use broca_core::provider::{Provider, StubProvider};
use broca_core::stub_plane::StubToolPlane;
use broca_core::{OutputEvent, RunError};
use broca_protocol::content::{AssistantMessage, ContentBlock, FinishReason};
use broca_protocol::request::StopCondition;
use broca_protocol::{
    BindIdentity, MessageId, NormalizedEvent, ProviderControl, RunId, SubmissionRequest, Usage,
};
use broca_session_loop::parts::{MemoryParts, SharedParts};
use broca_session_loop::run::{run, Seams};
use broca_session_loop::writer::Writer;
use broca_session_store::backend::{MemoryBackend, SessionAddr};
use broca_session_store::head::SessionTriple;
use broca_session_store::keys::DeploymentKey;
use broca_session_store::record::Record;
use broca_session_store::session::Session;
use tokio::sync::{mpsc, oneshot, Notify};

use super::{turn_receipt, StoreActor};
use crate::actor::{CancelOutcome, LineageCmd, LineageStatus, SendKey, SendOutcome};
use crate::executor::{
    RunExecutor, RunKind, StoreRunEnd, StoreRunError, StoreRunJob, StoreRunMode,
};
use std::sync::atomic::{AtomicUsize, Ordering};

/// Copy a state root for restart, omitting only the top-level `leases` entry.
/// Those leases belong to the old process, not the one opening the copy.
pub(super) fn copy_state_without_leases(from: &std::path::Path, to: &std::path::Path) {
    fn copy(from: &std::path::Path, to: &std::path::Path) {
        if std::fs::metadata(from).unwrap().is_dir() {
            std::fs::create_dir_all(to).unwrap();
            for entry in std::fs::read_dir(from).unwrap() {
                let entry = entry.unwrap();
                copy(&entry.path(), &to.join(entry.file_name()));
            }
        } else {
            std::fs::copy(from, to).unwrap();
        }
    }
    std::fs::create_dir_all(to).unwrap();
    for entry in std::fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        if entry.file_name() != "leases" {
            copy(&entry.path(), &to.join(entry.file_name()));
        }
    }
}

pub(super) fn text_step(id: &str, text: &str) -> Vec<NormalizedEvent> {
    vec![
        NormalizedEvent::Control(ProviderControl::AssistantMessage {
            message: AssistantMessage {
                message_id: MessageId(id.into()),
                content: vec![ContentBlock::Text { text: text.into() }],
            },
        }),
        NormalizedEvent::Control(ProviderControl::Finished {
            usage: Usage {
                input_tokens: Some(100),
                output_tokens: Some(20),
                ..Usage::default()
            },
            finish_reason: FinishReason::Stop,
            retries_used: 0,
        }),
    ]
}

/// A step that calls the `read` tool and asks for its result.
pub(super) fn read_step(id: &str) -> Vec<NormalizedEvent> {
    vec![
        NormalizedEvent::Control(ProviderControl::AssistantMessage {
            message: AssistantMessage {
                message_id: MessageId(id.into()),
                content: vec![ContentBlock::ToolCall(broca_protocol::content::ToolCall {
                    thought_signature: None,
                    provider_state: None,
                    tool_call_id: broca_protocol::ToolCallId("c1".into()),
                    tool_name: "read".into(),
                    input: serde_json::json!({}).into(),
                })],
            },
        }),
        NormalizedEvent::Control(ProviderControl::Finished {
            usage: Usage {
                input_tokens: Some(100),
                output_tokens: Some(20),
                ..Usage::default()
            },
            finish_reason: FinishReason::ToolCalls,
            retries_used: 0,
        }),
    ]
}

pub(super) fn bind() -> BindIdentity {
    BindIdentity::new("/project", "store-actor", "s1")
}

/// A scripted provider whose first step waits for `gate`, so a test can act while a run's start
/// is durable and its first model call is in flight. With `render_config`, it freezes that render
/// config into its runs, as a provider whose model takes media freezes its media profile. With
/// `notes_sends`, each step notes the request it sends on the seal its run gives it, as a
/// transport does, so a keep-warm can re-send those bytes.
#[derive(Clone)]
pub(super) struct Gated {
    pub(super) inner: StubProvider,
    pub(super) gate: Option<Arc<Notify>>,
    pub(super) render_config: Option<serde_json::Value>,
    pub(super) notes_sends: bool,
    /// When set, each call keeps its request's bytes while it waits at the gate, as a transport
    /// keeps a request's body for its call, and says it reached the gate.
    pub(super) hold: Option<Arc<Hold>>,
    /// When set, each attempt the script reports carries the digest this gives the step's
    /// request, as a transport records the digest of the body it sent, so a warm rebuilding that
    /// request from the records can match it.
    pub(super) attempt_digest: Option<AttemptDigest>,
    pub(super) draft_shape: Option<DraftShape>,
}

/// The digest a real transport would record for a step's request (see [`Gated::attempt_digest`]).
pub(super) type AttemptDigest =
    Arc<dyn Fn(&broca_protocol::request::CallOptions) -> String + Send + Sync>;
type DraftShape = Arc<
    dyn Fn(&broca_protocol::CallOptions) -> broca_core::request_shape::DraftedShape + Send + Sync,
>;

/// What a gated provider keeps of the call waiting at its gate (see [`Gated::hold`]).
#[derive(Default)]
pub(super) struct Hold {
    /// Marks the gated call as started at the transport, not waiting before dispatch.
    pub(super) begin_attempt: bool,
    /// Notified when a call reaches the gate, holding its request's bytes.
    pub(super) reached: Notify,
    /// The bytes of the request waiting, while it waits.
    pub(super) body_len: std::sync::atomic::AtomicUsize,
    /// The options of the latest call, held weakly: a test checks they are freed after the call.
    pub(super) options:
        std::sync::Mutex<Option<std::sync::Weak<broca_protocol::request::CallOptions>>>,
    pub(super) request_shapes: std::sync::Mutex<Option<broca_core::request_shape::RequestShapes>>,
}

#[async_trait]
impl broca_core::provider::Provider for Gated {
    fn set_request_shapes(&self, shapes: Option<&broca_core::request_shape::RequestShapes>) {
        if let Some(hold) = &self.hold {
            *hold.request_shapes.lock().unwrap() = shapes.cloned();
        }
    }

    async fn draft_request_shape(
        &self,
        opts: &Arc<broca_protocol::CallOptions>,
    ) -> Option<broca_core::request_shape::DraftedShape> {
        self.draft_shape.as_ref().map(|draft| draft(opts))
    }

    fn refusal_fallback_model(&self) -> Option<broca_protocol::ModelHandle> {
        serde_json::from_value(
            self.render_config
                .as_ref()?
                .get("refusal_fallback")?
                .get("model")?
                .clone(),
        )
        .ok()
    }

    fn refusal_fallback_context_limit(&self) -> Option<u64> {
        self.render_config
            .as_ref()?
            .get("refusal_fallback")?
            .get("context_limit")?
            .as_u64()
    }
    fn admit_temperature(&self, requested: Option<f64>) -> Option<f64> {
        match self.render_config.as_ref().and_then(|value| {
            serde_json::from_value::<broca_provider::wire::FrozenRenderConfig>(value.clone()).ok()
        }) {
            Some(frozen) => {
                broca_provider::families::admit_temperature(&frozen, Default::default(), requested)
            }
            None => broca_core::provider::Provider::admit_temperature(&self.inner, requested),
        }
    }
    async fn step_with_runtime(
        &self,
        step_id: broca_protocol::StepId,
        opts: Arc<broca_protocol::request::CallOptions>,
        runtime: broca_core::provider::StepRuntime,
    ) -> mpsc::Receiver<NormalizedEvent> {
        if let Some(hold) = &self.hold {
            *hold.options.lock().unwrap() = Some(Arc::downgrade(&opts));
        }
        let mut input = match runtime.seal {
            Some(seal) => {
                self.step_with_shutdown_seal(
                    step_id,
                    opts.clone(),
                    runtime.cancel,
                    runtime.deadline,
                    seal,
                )
                .await
            }
            None => {
                self.step_with_shared_cancel(
                    step_id,
                    opts.clone(),
                    runtime.cancel,
                    runtime.deadline,
                )
                .await
            }
        };
        let Some(hook) = runtime.attempt_hook else {
            return input;
        };
        let model = opts
            .target_model
            .as_ref()
            .expect("a run supplies its model")
            .model_id
            .clone();
        let (tx, rx) = mpsc::channel(64);
        tokio::spawn(async move {
            // Scripted providers have no socket send site. Exercise the real journal seam before
            // delivering their terminal evidence, using only facts supplied by the script.
            let mut events = Vec::new();
            while let Some(event) = input.recv().await {
                events.push(event);
            }
            let usage = events.iter().find_map(|event| match event {
                NormalizedEvent::Control(ProviderControl::Finished { usage, .. }) => Some(*usage),
                _ => None,
            });
            for event in events {
                if let NormalizedEvent::Control(ProviderControl::AttemptFinished { attempt }) =
                    &event
                {
                    let id = hook
                        .before_send(
                            broca_core::run::PhysicalSend {
                                attempt: attempt.attempt,
                                send_index: 1,
                                endpoint_host: "example.com".into(),
                                model_sent: model.clone(),
                                request_body_bytes: attempt.request_body_len,
                                compressed: false,
                                account_ref: None,
                                auth_refreshed: false,
                                speed_requested: None,
                                warm: None,
                            },
                            Default::default(),
                        )
                        .await
                        .unwrap();
                    let outcome =
                        serde_json::from_value(serde_json::to_value(&attempt.outcome).unwrap())
                            .unwrap();
                    let complete = attempt.outcome == broca_protocol::AttemptOutcome::Complete;
                    let envelope = broca_records::record::AttemptEnvelope {
                        outcome,
                        sent_at_ms: attempt.sent_at_ms,
                        finished_at_ms: Some(attempt.ts_ms),
                        usage: usage.filter(|_| complete),
                        finish_reason: complete.then_some(broca_protocol::FinishReason::Stop),
                        ..Default::default()
                    };
                    hook.finished(id, attempt.clone(), outcome, Some(envelope))
                        .await
                        .unwrap();
                }
                if tx.send(event).await.is_err() {
                    break;
                }
            }
        });
        rx
    }

    fn render_config_blob(&self) -> serde_json::Value {
        match &self.render_config {
            Some(config) => config.clone(),
            None => broca_core::provider::Provider::render_config_blob(&self.inner),
        }
    }

    fn renderer_version(&self) -> u32 {
        if self.render_config.as_ref().is_some_and(|config| {
            config["family_id"] == "anthropic_messages" && config["renderer_version"] == 4
        }) {
            return 4;
        }
        self.inner.renderer_version()
    }

    fn render_config_blob_for_version(&self, renderer_version: u32) -> serde_json::Value {
        match &self.render_config {
            Some(config) => config.clone(),
            None => broca_core::provider::Provider::render_config_blob_for_version(
                &self.inner,
                renderer_version,
            ),
        }
    }

    async fn step(
        &self,
        step_id: broca_protocol::StepId,
        opts: &broca_protocol::request::CallOptions,
    ) -> mpsc::Receiver<NormalizedEvent> {
        // The request's bytes, rendered as JSON, stand in for the body a transport holds while
        // its call is in flight.
        let body = self.hold.as_ref().map(|hold| {
            let body = serde_json::to_vec(opts).unwrap();
            hold.body_len
                .store(body.len(), std::sync::atomic::Ordering::SeqCst);
            hold.reached.notify_one();
            body
        });
        if let Some(gate) = &self.gate {
            gate.notified().await;
        }
        drop(body);
        let events = self.inner.step(step_id, opts).await;
        let Some(digest) = &self.attempt_digest else {
            return events;
        };
        let sha256 = digest(opts);
        let mut events = events;
        let (tx, rx) = mpsc::channel(64);
        tokio::spawn(async move {
            while let Some(mut event) = events.recv().await {
                if let NormalizedEvent::Control(ProviderControl::AttemptFinished { attempt }) =
                    &mut event
                {
                    attempt.request_body_sha256.clone_from(&sha256);
                }
                if tx.send(event).await.is_err() {
                    break;
                }
            }
        });
        rx
    }

    async fn step_with_shutdown_seal(
        &self,
        step_id: broca_protocol::StepId,
        opts: Arc<broca_protocol::request::CallOptions>,
        cancel: tokio_util::sync::CancellationToken,
        deadline: Option<tokio::time::Instant>,
        seal: broca_core::ShutdownSeal,
    ) -> mpsc::Receiver<NormalizedEvent> {
        let started = self.hold.as_ref().is_some_and(|hold| hold.begin_attempt);
        if started {
            assert!(seal.begin_attempt(), "the transport can start its attempt");
        }
        if self.notes_sends {
            let body = broca_core::provider::Provider::render_request(self, &opts);
            seal.note_sent(
                broca_core::SentRequest {
                    step_id,
                    sha256: broca_core::render::request_digest_hex(&body),
                    body: Arc::new(body),
                    sent_at_ms: crate::actor::epoch_ms(),
                    route: broca_core::refusal_fallback::StepRoute::Source,
                    facts: None,
                },
                None,
            );
        }
        let events = broca_core::provider::Provider::step_with_shared_cancel(
            self, step_id, opts, cancel, deadline,
        )
        .await;
        if started {
            seal.end_attempt();
        }
        events
    }
}

/// Runs each store job through the new loop's admission and run, over a scripted provider.
pub(super) struct LoopExecutor {
    pub(super) provider: Gated,
    pub(super) model_trial:
        Option<Arc<dyn broca_session_loop::account_move::AccountContinue<Gated>>>,
    pub(super) admission_error: Option<RunError>,
    pub(super) next_render_config: std::sync::Mutex<Option<serde_json::Value>>,
    pub(super) next_readiness_error: std::sync::Mutex<Option<broca_protocol::ProviderError>>,
    /// Override admission's stored run-start time, including an unknown historical time.
    pub(super) start_time: Option<Arc<std::sync::Mutex<Option<u64>>>>,
    /// When set, a run drained from the queue signals the first `Notify` and waits on the second
    /// before its admission, so a test can act while the drain has started a run whose start
    /// isn't durable yet.
    pub(super) drain_gate: Option<(Arc<Notify>, Arc<Notify>)>,
    /// The planes the executor offers the session's runs.
    pub(super) planes: Planes,
    pub(super) tool_dispatches: Option<Arc<std::sync::Mutex<Vec<String>>>>,
    pub(super) tool_batches: Option<Arc<AtomicUsize>>,
    pub(super) approvals: Option<Arc<AtomicUsize>>,
    /// Holds the tool plane's batch close after tool results are durable.
    pub(super) batch_close_gate: Option<(Arc<Notify>, Arc<Notify>)>,
    /// When set, each tool call's approval signals the first `Notify` and waits on the second,
    /// so a test can act after a step that called tools was appended and before its batch's
    /// intents make it durable.
    pub(super) approval_gate: Option<(Arc<Notify>, Arc<Notify>)>,
    /// Holds the close hook until a test has started a read during teardown.
    pub(super) close_gate: Option<Arc<Notify>>,
    /// What the `read` tool answers.
    pub(super) tool_text: String,
    /// What the catalog says can replace a frozen tool definition at a prefix rebuild.
    pub(super) compatible_tools: std::sync::Mutex<Vec<broca_core::tool_plane::CompatibleTool>>,
    /// Whether each model call first waits for the media the actor sends the run, as a run
    /// whose provider renders media does.
    pub(super) waits_for_media: bool,
    /// The count of the person's steers the actor handed the latest run, as the module's
    /// executor hands it to the run's tool calls.
    pub(super) steer_yields: std::sync::Mutex<Option<broca_core::tool_plane::SteerYields>>,
    /// Whether each run the actor started was at a prefix rebuild or applied a pending change
    /// (`RunControl::rebuild_point`), in order.
    pub(super) rebuild_points: Arc<std::sync::Mutex<Vec<bool>>>,
    /// The credential selection each fresh run freezes, as the module's executor freezes the
    /// account routing chose; `None` freezes none.
    pub(super) auth_selection: Option<broca_records::record::AuthSelection>,
    /// The window routing gives a run on each model, by model id. A caller's limit only lowers it.
    pub(super) windows: std::collections::BTreeMap<&'static str, u64>,
}

/// Waits for the media the actor sends a run, without rendering any.
struct MediaWait(tokio::sync::Mutex<Option<crate::store_media::StoreRunMediaWait>>);

struct FailedReadiness(broca_protocol::ProviderError);

#[async_trait]
impl broca_session_loop::run::ModelCallReady for FailedReadiness {
    async fn ready(&self) -> Result<(), broca_protocol::ProviderError> {
        Err(self.0.clone())
    }
}

#[async_trait]
impl broca_session_loop::run::ModelCallReady for MediaWait {
    async fn ready(&self) -> Result<(), broca_protocol::ProviderError> {
        if let Some(wait) = self.0.lock().await.take() {
            let _ = wait.await;
        }
        Ok(())
    }
}

/// Allows every call, once the test lets it (see [`LoopExecutor::approval_gate`]).
struct GatedApproval(Option<(Arc<Notify>, Arc<Notify>)>, Option<Arc<AtomicUsize>>);

#[async_trait]
impl broca_core::capability::ApprovalPolicy for GatedApproval {
    async fn decide(&self, call: &broca_protocol::ToolCall) -> broca_protocol::ApprovalResponse {
        if let Some(count) = &self.1 {
            count.fetch_add(1, Ordering::SeqCst);
        }
        if let Some((reached, release)) = &self.0 {
            reached.notify_one();
            release.notified().await;
        }
        broca_protocol::ApprovalResponse::Allow {
            tool_call_id: call.tool_call_id.clone(),
        }
    }
}

/// The hook and compaction planes a test executor offers, standing in for the ones the module's
/// executor reaches over the daemon; none by default. With `tool_gate`, each tool call's
/// dispatch signals the first `Notify` and waits on the second, so a test can act while a call
/// is in flight (see [`GatedTools`]).
#[derive(Clone, Default)]
pub(super) struct Planes {
    pub(super) hooks: Option<Arc<dyn broca_core::HookPlane>>,
    pub(super) compaction: Option<Arc<dyn broca_core::CompactionPlane>>,
    pub(super) tool_gate: Option<(Arc<Notify>, Arc<Notify>)>,
    /// When set, `read`'s provider refuses each call because it now serves another major of
    /// the tool, with this refusal detail.
    pub(super) major_changed: Option<serde_json::Value>,
    /// The request each fork question was asked on, in order. Every question is answered.
    pub(super) fork_bases: Arc<std::sync::Mutex<Vec<broca_protocol::CallOptions>>>,
    /// What new sends ask about their model list; none by default.
    pub(super) send_list: Option<Arc<dyn crate::executor::SendListCheck>>,
}

/// The test executors' tool plane: the stub plane answering the `read` tool with `text`, whose
/// dispatches each wait on `gate` when one is set, after the call was sent.
pub(super) struct GatedTools {
    inner: StubToolPlane,
    gate: Option<(Arc<Notify>, Arc<Notify>)>,
    batch_close_gate: Option<(Arc<Notify>, Arc<Notify>)>,
    dispatches: Option<Arc<std::sync::Mutex<Vec<String>>>>,
    batches: Option<Arc<AtomicUsize>>,
    major_changed: Option<serde_json::Value>,
    compatible_tools: Vec<broca_core::tool_plane::CompatibleTool>,
}

impl GatedTools {
    pub(super) fn new(text: &str, gate: Option<(Arc<Notify>, Arc<Notify>)>) -> Self {
        Self {
            inner: StubToolPlane::new()
                .with_canned_text("read", text)
                .with_canned_text("reader", text),
            gate,
            batch_close_gate: None,
            dispatches: None,
            batches: None,
            major_changed: None,
            compatible_tools: Vec::new(),
        }
    }
}

#[async_trait]
impl broca_core::tool_plane::ToolPlane for GatedTools {
    async fn compatible_tools(
        &self,
        _: &BindIdentity,
        _: Option<&broca_protocol::SessionScope>,
        _: &broca_records::record::PlanManifest,
    ) -> Vec<broca_core::tool_plane::CompatibleTool> {
        self.compatible_tools.clone()
    }

    async fn batch_started(
        &self,
        ctx: &broca_core::tool_plane::BatchCtx,
        calls: &[broca_protocol::ToolCall],
        manifest: &broca_core::ToolManifest,
    ) -> Result<(), broca_core::tool_plane::ToolPlaneError> {
        if let Some(count) = &self.batches {
            count.fetch_add(1, Ordering::SeqCst);
        }
        self.inner.batch_started(ctx, calls, manifest).await
    }

    async fn dispatch(
        &self,
        ctx: &broca_core::tool_plane::BatchCtx,
        call: &broca_protocol::ToolCall,
    ) -> broca_core::tool_plane::DispatchResult {
        if let Some(dispatches) = &self.dispatches {
            dispatches.lock().unwrap().push(call.tool_call_id.0.clone());
        }
        if let Some((reached, release)) = &self.gate {
            reached.notify_one();
            release.notified().await;
        }
        if let Some(refusal) = &self.major_changed {
            return broca_core::tool_plane::DispatchResult::Refused {
                result: broca_protocol::content::ToolResult {
                    tool_call_id: call.tool_call_id.clone(),
                    output: broca_protocol::content::ToolOutput::error(
                        "tool/route rejected: tool_major_changed",
                    ),
                    cut: None,
                    provider_error_code: None,
                    refused: false,
                    is_error: true,
                }
                .into(),
                code: "tool_major_changed".into(),
                detail: broca_core::tool_plane::refusal_detail("aft", Some(refusal)),
            };
        }
        self.inner.dispatch(ctx, call).await
    }

    fn dispatch_target(
        &self,
        _ctx: &broca_core::tool_plane::BatchCtx,
        _call_id: &broca_protocol::ToolCallId,
    ) -> Option<String> {
        self.major_changed.as_ref().map(|_| "aft".into())
    }

    async fn batch_finished(
        &self,
        ctx: &broca_core::tool_plane::BatchCtx,
    ) -> Result<(), broca_core::tool_plane::ToolPlaneError> {
        if let Some((reached, release)) = &self.batch_close_gate {
            reached.notify_one();
            release.notified().await;
        }
        self.inner.batch_finished(ctx).await
    }
}

/// A provider that no catalog carries. The test executor's runs on it borrow the rows of
/// [`LENDS`].
pub(super) const BORROWS: &str = "borrows-rows";
pub(super) const LENDS: &str = "xai";

pub(super) fn executor(
    steps: Vec<Vec<NormalizedEvent>>,
    gate: Option<Arc<Notify>>,
) -> LoopExecutor {
    LoopExecutor {
        admission_error: None,
        next_render_config: Default::default(),
        next_readiness_error: Default::default(),
        start_time: None,
        provider: Gated {
            inner: StubProvider::new(steps),
            gate,
            render_config: None,
            notes_sends: false,
            hold: None,
            attempt_digest: None,
            draft_shape: None,
        },
        model_trial: None,
        drain_gate: None,
        planes: Planes::default(),
        tool_dispatches: None,
        tool_batches: None,
        approvals: None,
        batch_close_gate: None,
        approval_gate: None,
        close_gate: None,
        tool_text: "file contents".into(),
        compatible_tools: Default::default(),
        waits_for_media: false,
        steer_yields: Default::default(),
        rebuild_points: Default::default(),
        auth_selection: None,
        windows: Default::default(),
    }
}

#[async_trait]
impl RunExecutor for LoopExecutor {
    async fn move_setup(
        &self,
        request: &broca_wire::head_import::SealMoveList,
    ) -> Result<crate::store_import::MoveSetup, crate::executor::ModelFactsError> {
        Ok(super::move_in_tests::setup_for(request))
    }

    async fn on_session_close(&self, _: &broca_protocol::BindIdentity) {
        if let Some(release) = &self.close_gate {
            release.notified().await;
        }
    }

    fn joining_temperature(
        &self,
        model: &broca_protocol::request::ModelHandle,
        frozen: &serde_json::Value,
        requested: f64,
    ) -> Option<Option<f64>> {
        super::differential::temperature::current_temperature(model, frozen, requested)
    }

    async fn fork_call(
        &self,
        job: crate::executor::ForkCallJob,
    ) -> crate::executor::ForkCallOutcome {
        self.planes.fork_bases.lock().unwrap().push(job.base.opts);
        crate::executor::ForkCallOutcome::Answered {
            answer: "the fork's answer".into(),
            finish: "end_turn".into(),
            usage: Default::default(),
        }
    }

    fn hook_plane(&self) -> Option<Arc<dyn broca_core::HookPlane>> {
        self.planes.hooks.clone()
    }

    fn send_list_check(&self) -> Option<Arc<dyn crate::executor::SendListCheck>> {
        self.planes.send_list.clone()
    }

    fn compaction_plane(&self) -> Option<Arc<dyn broca_core::CompactionPlane>> {
        self.planes.compaction.clone()
    }

    async fn execute_on_store(
        &self,
        job: StoreRunJob,
        out: mpsc::Sender<OutputEvent>,
    ) -> StoreRunEnd {
        let overridden = self
            .next_render_config
            .lock()
            .unwrap()
            .take()
            .map(|config| Gated {
                render_config: Some(config),
                ..self.provider.clone()
            });
        let provider = overridden.as_ref().unwrap_or(&self.provider);
        self.execute_with_accounts(
            job,
            out,
            provider,
            provider.render_config.as_ref(),
            self.model_trial.as_deref(),
        )
        .await
    }
}

impl LoopExecutor {
    pub(super) async fn execute_with_provider<P: Provider>(
        &self,
        job: StoreRunJob,
        out: mpsc::Sender<OutputEvent>,
        provider: &P,
        render_config: Option<&serde_json::Value>,
    ) -> StoreRunEnd {
        self.execute_with_accounts(job, out, provider, render_config, None)
            .await
    }

    async fn execute_with_accounts<P: Provider>(
        &self,
        job: StoreRunJob,
        out: mpsc::Sender<OutputEvent>,
        provider: &P,
        render_config: Option<&serde_json::Value>,
        accounts: Option<&dyn broca_session_loop::account_move::AccountContinue<P>>,
    ) -> StoreRunEnd {
        let StoreRunJob {
            mut req,
            mut control,
            mut writer,
            mut parts,
            mode,
            media,
            keep_warm,
            ..
        } = job;
        let media_wait = media.filter(|_| self.waits_for_media).map(|media| {
            Arc::new(MediaWait(tokio::sync::Mutex::new(Some(media))))
                as Arc<dyn broca_session_loop::run::ModelCallReady>
        });
        let readiness = self
            .next_readiness_error
            .lock()
            .unwrap()
            .take()
            .map(|error| {
                Arc::new(FailedReadiness(error)) as Arc<dyn broca_session_loop::run::ModelCallReady>
            })
            .or(media_wait);
        // The module's executor admits a run's context limit from the caller's override when
        // the send names one.
        control.admitted_context_limit = control.admitted_context_limit.or(req.context_limit);
        if let Some(&window) = self.windows.get(req.model.model_id.as_str()) {
            let asked = control.admitted_context_limit;
            control.admitted_context_limit = Some(asked.map_or(window, |asked| asked.min(window)));
        }
        if mode == StoreRunMode::Fresh {
            if req.model.provider_module_id == BORROWS {
                control.served_provider = Some(LENDS.into());
            }
            self.rebuild_points
                .lock()
                .unwrap()
                .push(control.rebuild_point);
            control.auth_selection = self.auth_selection.clone().or(control.auth_selection);
            if let Some(config) = render_config {
                if let Err(error) = crate::reconcile_note_route(
                    &mut control,
                    &mut req,
                    writer.operations().plan.as_ref(),
                    parts.as_ref(),
                    config,
                ) {
                    return StoreRunEnd {
                        parts,
                        result: Err(StoreRunError::Admission(error)),
                    };
                }
            }
        }
        if let (Some((reached, release)), Some(_)) = (&self.drain_gate, &req.submission_id) {
            reached.notify_one();
            release.notified().await;
        }
        if let Some(error) = &self.admission_error {
            return StoreRunEnd {
                parts,
                result: Err(StoreRunError::Admission(error.clone())),
            };
        }
        let result = async {
            let admission = if mode != StoreRunMode::Fresh {
                None
            } else {
                Some(
                    broca_session_loop::admit::admission(
                        &mut req,
                        &control,
                        provider,
                        writer.operations(),
                        self.start_time
                            .as_ref()
                            .map(|time| *time.lock().unwrap())
                            .unwrap_or_else(|| {
                                Some(control.clock.as_ref().map_or(1, |clock| clock.now_ms()))
                            }),
                    )
                    .map_err(StoreRunError::Admission)?,
                )
            };
            let mut tools = GatedTools::new(&self.tool_text, self.planes.tool_gate.clone());
            tools.batch_close_gate.clone_from(&self.batch_close_gate);
            tools.dispatches.clone_from(&self.tool_dispatches);
            tools.batches.clone_from(&self.tool_batches);
            tools.major_changed.clone_from(&self.planes.major_changed);
            tools
                .compatible_tools
                .clone_from(&self.compatible_tools.lock().unwrap());
            // The wall clock, as the module's executor reads it: a queued ordered send's expiry
            // is judged at a run's boundaries by the same clock the run reads.
            let now = || {
                control.clock.as_ref().map_or_else(
                    || broca_core::clock::epoch_millis().unwrap_or(0),
                    |clock| clock.now_ms(),
                )
            };
            let approval = GatedApproval(self.approval_gate.clone(), self.approvals.clone());
            *self.steer_yields.lock().unwrap() = control.steer_yields.clone();
            let seams = Seams {
                ordered: None,
                steer_yields: control.steer_yields.clone(),
                provider,
                tools: &tools,
                bind: req.session.clone(),
                out: Some(&out),
                cancel: control.cancel.clone().unwrap_or_default(),
                // A test asks a run to stop for a restart through its control, as the module does
                // on stop.
                stop: control.stop_requested.clone().unwrap_or_default(),
                held: None,
                approval: &approval,
                hook_plane: control.hook_plane.clone(),
                now_ms: &now,
                session_address: None,
                compaction_plane: control.compaction_plane.as_deref(),
                compaction_session: control.compaction_session.clone(),
                // The module's executor has every store run tell the compaction provider of
                // the session's changes outside its steps (`Seams::compaction_changes`).
                compaction_changes: true,
                keep_warm,
                account_reports: None,
                max_same_account_wait: Default::default(),
                auth_selection: self.auth_selection.clone(),
                step_progress: control.step_progress.clone(),
                accepting_drain: control.accepting_drain.clone(),
                model_call_ready: readiness,
                shutdown_seal: control.shutdown_seal.clone(),
                pause_for_auth_at_start: None,
                account_continue: accounts,
            };
            // The test's credential is always ready, so a sign-in pause resumes.
            match (admission, mode) {
                (Some(admission), _) => run(&mut writer, parts.as_mut(), admission, &seams).await,
                (None, StoreRunMode::Seal(cause)) => {
                    broca_session_loop::seal(&mut writer, parts.as_ref(), &seams, cause).await
                }
                (None, _) => {
                    broca_session_loop::run::resume(&mut writer, parts.as_ref(), &seams).await
                }
            }
            .map_err(StoreRunError::Loop)
        }
        .await;
        StoreRunEnd { parts, result }
    }
}

/// A store actor over a new session in memory, serving on its own task, and the backend it
/// writes to.
pub(super) async fn actor(
    executor: LoopExecutor,
) -> (
    Commands,
    tokio::task::JoinHandle<Session<&'static MemoryBackend>>,
    &'static MemoryBackend,
) {
    actor_with(executor, SharedParts::new(Box::new(MemoryParts::default()))).await
}

/// [`actor`] over the setup parts store `parts`, which a reopened actor can share.
pub(super) async fn actor_with(
    executor: LoopExecutor,
    parts: SharedParts,
) -> (
    Commands,
    tokio::task::JoinHandle<Session<&'static MemoryBackend>>,
    &'static MemoryBackend,
) {
    actor_with_seed_gate(executor, parts, None).await
}

/// [`actor_with`], optionally holding the live projector's initial seed.
pub(super) async fn actor_with_seed_gate(
    executor: LoopExecutor,
    parts: SharedParts,
    seed_gate: Option<Arc<Notify>>,
) -> (
    Commands,
    tokio::task::JoinHandle<Session<&'static MemoryBackend>>,
    &'static MemoryBackend,
) {
    let backend: &'static MemoryBackend = Box::leak(Box::default());
    let session = Session::create(
        backend,
        SessionAddr(ADDR.into()),
        triple(),
        &deployment(),
        false,
    )
    .await
    .unwrap();
    let actor = StoreActor::new(bind(), session, Arc::new(executor), Box::new(parts));
    let actor = match seed_gate {
        Some(gate) => actor.with_readers_held(Arc::new(move || backend), gate),
        None => actor.with_readers(Arc::new(move || backend)),
    };
    let (commands, receiver) = mpsc::unbounded_channel();
    let served = tokio::spawn(actor.serve(receiver));
    (Commands::over(commands, backend), served, backend)
}

pub(super) const ADDR: &str = "0123456789abcdef";

pub(super) fn triple() -> SessionTriple {
    SessionTriple {
        project_root: "/project".into(),
        harness: "store-actor".into(),
        session: "s1".into(),
    }
}

pub(super) fn deployment() -> DeploymentKey {
    DeploymentKey::new(1, &[7; 32])
}

/// A store actor over the session `backend` already holds, loaded as a module opening it after
/// a restart loads it.
pub(super) async fn reopen(
    backend: &'static MemoryBackend,
    executor: Arc<LoopExecutor>,
    parts: &SharedParts,
) -> (
    Commands,
    tokio::task::JoinHandle<Session<&'static MemoryBackend>>,
) {
    let session = Session::load(backend, SessionAddr(ADDR.into()), &triple(), &deployment())
        .await
        .unwrap();
    let actor = StoreActor::new(bind(), session, executor, Box::new(parts.clone()))
        .with_readers(Arc::new(move || backend));
    let (commands, receiver) = mpsc::unbounded_channel();
    (
        Commands::over(commands, backend),
        tokio::spawn(actor.serve(receiver)),
    )
}

pub(super) fn request(text: &str) -> SubmissionRequest {
    serde_json::from_value(serde_json::json!({
        "model": {"provider_module_id": "stub", "model_id": "m"},
        "input": [{"role": "user", "content": [{"type": "text", "text": text}]}],
        "tools": [{
            "name": "read",
            "description": "reads a file",
            "input_schema": {"type": "object"},
        }],
        "policy_allowed": ["read"],
        "stop_when": [{"type": "step_count", "n": 3}],
    }))
    .unwrap()
}

/// One caller of one session, which shapes each send as a real caller does. Only the session's
/// creating send names its tools: the session freezes them, and a later send that names tools is
/// refused. A later new send leaves them out and runs on the latest run's tools. A retry, under
/// the run id or send id of an earlier send, names tools exactly when that earlier send did, so
/// it repeats the earlier request. Each session a test drives keeps its own caller, so the two
/// sides of a comparison, given the same sends, send the same requests.
#[derive(Debug, Default)]
pub(super) struct Caller {
    sends: std::sync::Mutex<Sends>,
}

/// What a [`Caller`] has sent.
#[derive(Debug, Default)]
struct Sends {
    /// Whether the session exists: its creating send was sent, by this caller or elsewhere.
    created: bool,
    /// Every send this caller made: its run id, its send id, and whether it named tools.
    earlier: Vec<(String, Option<String>, bool)>,
}

impl Caller {
    /// `request` as this caller sends it as the run `run_id` under `key`.
    pub(super) fn shape(
        &self,
        run_id: &str,
        key: &SendKey,
        mut request: SubmissionRequest,
    ) -> SubmissionRequest {
        let mut sends = self.sends.lock().unwrap();
        let send_id = key.send_id();
        let names_tools = sends
            .earlier
            .iter()
            .find(|(run, id, _)| run == run_id || (send_id.is_some() && id.as_deref() == send_id))
            .map_or(!sends.created, |(_, _, named)| *named);
        if !names_tools {
            request.tools = None;
        }
        sends.created = true;
        sends
            .earlier
            .push((run_id.to_owned(), send_id.map(str::to_owned), names_tools));
        request
    }

    /// Notes that the session already exists, created elsewhere (by an import, or by records a
    /// test wrote itself): every new send this caller makes is a later send.
    pub(super) fn joins_existing(&self) {
        self.sends.lock().unwrap().created = true;
    }
}

/// The command channel of a store actor in these tests, with the caller whose sends reach its
/// session. Every actor over one backend shares one caller, so the sends to an actor reopened
/// over a session come from the caller that created it.
#[derive(Debug, Clone)]
pub(super) struct Commands {
    sender: mpsc::UnboundedSender<LineageCmd>,
    caller: Arc<Caller>,
}

impl Commands {
    /// The channel `sender` to an actor over the session `backend` holds.
    pub(super) fn over<B>(sender: mpsc::UnboundedSender<LineageCmd>, backend: &'static B) -> Self {
        // Keyed by the backend's address: every backend here is leaked, so no address is reused.
        static CALLERS: std::sync::OnceLock<
            std::sync::Mutex<std::collections::HashMap<usize, Arc<Caller>>>,
        > = std::sync::OnceLock::new();
        let caller = CALLERS
            .get_or_init(Default::default)
            .lock()
            .unwrap()
            .entry(std::ptr::from_ref(backend) as usize)
            .or_default()
            .clone();
        Self { sender, caller }
    }

    /// The caller whose sends reach the actor's session.
    pub(super) fn caller(&self) -> &Caller {
        &self.caller
    }
}

impl std::ops::Deref for Commands {
    type Target = mpsc::UnboundedSender<LineageCmd>;

    fn deref(&self) -> &Self::Target {
        &self.sender
    }
}

pub(super) async fn send(commands: &Commands, run_id: &str, text: &str) -> SendOutcome {
    send_with(commands, run_id, request(text), SendKey::Minted).await
}

pub(super) async fn send_with(
    commands: &Commands,
    run_id: &str,
    request: SubmissionRequest,
    key: SendKey,
) -> SendOutcome {
    send_as(
        commands,
        run_id,
        request,
        key,
        broca_protocol::Delivery::Queue,
    )
    .await
}

/// A send with the delivery mode `delivery`.
pub(super) async fn send_as(
    commands: &Commands,
    run_id: &str,
    request: SubmissionRequest,
    key: SendKey,
    delivery: broca_protocol::Delivery,
) -> SendOutcome {
    send_labelled(commands, run_id, request, key, delivery, None).await
}

/// A send with the delivery mode `delivery`, naming the session label `session_class`, as the
/// session's caller sends it.
pub(super) async fn send_labelled(
    commands: &Commands,
    run_id: &str,
    request: SubmissionRequest,
    key: SendKey,
    delivery: broca_protocol::Delivery,
    session_class: Option<&str>,
) -> SendOutcome {
    let request = commands.caller.shape(run_id, &key, request);
    send_exactly(commands, run_id, request, key, delivery, session_class).await
}

/// [`send_labelled`], sending `request` exactly as given, whatever the session's caller would
/// send.
pub(super) async fn send_exactly(
    commands: &mpsc::UnboundedSender<LineageCmd>,
    run_id: &str,
    request: SubmissionRequest,
    key: SendKey,
    delivery: broca_protocol::Delivery,
    session_class: Option<&str>,
) -> SendOutcome {
    let (reply, answer) = oneshot::channel();
    commands
        .send(LineageCmd::Send {
            send: crate::session_cmd::ActorSend {
                opening_agent_id: None,
                list_wait: Default::default(),
                session_class: session_class.map(str::to_owned),
                retention: None,
                stop_sequences_named: false,
                conversation_key: None,
                title: None,
                run_id: Some(RunId(run_id.into())),
                request: Box::new(request),
                kind: RunKind::FreshOrResume,
                key,
                skip_materialization: false,
                delivery,
                plan: None,
                order: None,
            },
            reply,
        })
        .unwrap();
    answer.await.unwrap()
}

/// A send keyed by the caller's `send_id` `k`, whose run id is `r-k`.
async fn keyed(commands: &Commands, k: &str, text: &str) -> SendOutcome {
    send_with(
        commands,
        &format!("r-{k}"),
        request(text),
        SendKey::SendId(k.into()),
    )
    .await
}

/// How many runs the session's open log started.
async fn starts(session: &Session<&'static MemoryBackend>) -> usize {
    session
        .open_log_records()
        .await
        .unwrap()
        .iter()
        .filter(|(_, record)| matches!(record, Record::RunStart(_)))
        .count()
}

fn finished(run_id: &str) -> SendOutcome {
    SendOutcome::Finished {
        run_id: RunId(run_id.into()),
        reason: broca_protocol::RunFinishReason::Completed,
        delivered: Some(turn_receipt(&RunId(run_id.into()))),
    }
}

/// A provider step that fails because the credential needs signing in again.
pub(super) fn auth_failure() -> Vec<NormalizedEvent> {
    vec![NormalizedEvent::Control(ProviderControl::Error {
        error: serde_json::from_value(serde_json::json!({
            "class": "auth",
            "message": "sign in again",
            "status": 401
        }))
        .unwrap(),
        retries_used: 0,
    })]
}

pub(super) async fn status(commands: &mpsc::UnboundedSender<LineageCmd>) -> LineageStatus {
    let (reply, answer) = oneshot::channel();
    commands.send(LineageCmd::Status { reply }).unwrap();
    answer.await.unwrap()
}

/// Waits until the session is idle again.
pub(super) async fn idle(commands: &mpsc::UnboundedSender<LineageCmd>) {
    for _ in 0..500 {
        if status(commands).await == LineageStatus::Idle {
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
    panic!("the session never went idle");
}

/// The text blocks of the session's window, in order, with released content read back.
pub(super) async fn texts(session: &Session<&'static MemoryBackend>) -> Vec<String> {
    let conversation = session.conversation();
    let mut texts = Vec::new();
    for ordinal in conversation.window_start()..=conversation.placed {
        if conversation.window_message(ordinal).is_none() {
            continue;
        }
        let message = session.window_message_whole(ordinal).await.unwrap();
        texts.extend(message.content.iter().filter_map(|block| match block {
            ContentBlock::Text { text } => Some(text.to_string()),
            _ => None,
        }));
    }
    texts
}

#[cfg(feature = "test-clock")]
#[tokio::test]
async fn recovery_registration_syncs_once_across_three_runs_in_one_actor() {
    use crate::store_open::recovery_index as index;
    let root = broca_test_support::scratch_root()
        .join(format!("store-registration-cost-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    let live = root.join("live");
    index::prepare_complete_for_test(&live).unwrap();
    let backend: &'static MemoryBackend = Box::leak(Box::default());
    let session = Session::create(
        backend,
        SessionAddr(ADDR.into()),
        triple(),
        &deployment(),
        false,
    )
    .await
    .unwrap();
    let gate = Arc::new(Notify::new());
    let actor = StoreActor::new(
        bind(),
        session,
        Arc::new(executor(
            vec![
                text_step("a1", "one"),
                text_step("a2", "two"),
                text_step("a3", "three"),
            ],
            Some(gate.clone()),
        )),
        Box::new(MemoryParts::default()),
    )
    .with_recovery_index(live.clone())
    .with_readers(Arc::new(move || backend));
    let (sender, receiver) = mpsc::unbounded_channel();
    let commands = Commands::over(sender, backend);
    let served = tokio::spawn(actor.serve(receiver));
    let addr = SessionAddr(broca_core::session_addr(&bind()));
    let mut syncs = Vec::new();
    for n in 1..=3 {
        let before = index::sync_counts_for_test();
        assert!(matches!(
            send(&commands, &format!("r{n}"), "hello").await,
            SendOutcome::Active { .. }
        ));
        if n == 1 {
            // Capture the durable index while the first model step is held, with its start
            // already acknowledged. Discovery after a crash cannot depend on the actor field.
            let cut = root.join("cut");
            let directory = "recovery-candidates";
            std::fs::create_dir_all(cut.join(directory)).unwrap();
            for name in ["complete", addr.0.as_str()] {
                std::fs::copy(
                    live.join(directory).join(name),
                    cut.join(directory).join(name),
                )
                .unwrap();
            }
            assert_eq!(
                index::members_for_test(&cut).unwrap().unwrap(),
                vec![addr.clone()]
            );
        }
        gate.notify_one();
        broca_test_support::wait_until("the registered actor finishes its run", || async {
            match status(&commands).await {
                LineageStatus::Idle => Ok(()),
                other => Err(format!("{other:?}")),
            }
        })
        .await;
        let after = index::sync_counts_for_test();
        syncs.push((after.0 - before.0, after.1 - before.1));
    }
    assert_eq!(
        syncs,
        [(1, 1), (0, 0), (0, 0)],
        "only the first run may sync the recovery member and its directory"
    );
    assert_eq!(index::members_for_test(&live).unwrap().unwrap(), vec![addr]);
    let before_close = index::sync_counts_for_test();
    drop(commands);
    served.await.unwrap();
    assert!(index::members_for_test(&live).unwrap().unwrap().is_empty());
    assert_eq!(
        index::sync_counts_for_test(),
        before_close,
        "retirement needs no durable unlink"
    );
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test]
async fn restart_admission_keeps_immutable_authorization_reads_available() {
    fn owner(outcome: crate::store_reads::StoreReadOutcome) -> serde_json::Value {
        let crate::store_reads::StoreReadOutcome::Served(reply) = outcome else {
            panic!("authorization must remain answerable during restart admission")
        };
        let crate::store_reads::StoreReadReply::AuthorizationOwnership(value) = *reply else {
            panic!("the ownership request must return ownership")
        };
        serde_json::to_value(value.unwrap()).unwrap()
    }
    let parts = SharedParts::new(Box::new(MemoryParts::default()));
    let (commands, served, backend) =
        actor_with(executor(vec![text_step("a1", "done")], None), parts.clone()).await;
    assert!(matches!(
        send(&commands, "r1", "hello").await,
        SendOutcome::Active { .. }
    ));
    broca_test_support::wait_until("the seed run completes", || async {
        match status(&commands).await {
            LineageStatus::Idle => Ok(()),
            other => Err(format!("{other:?}")),
        }
    })
    .await;
    drop(commands);
    served.await.unwrap();
    let session = Session::load(backend, SessionAddr(ADDR.into()), &triple(), &deployment())
        .await
        .unwrap();
    let mut actor = StoreActor::new(
        bind(),
        session,
        Arc::new(executor(Vec::new(), None)),
        Box::new(parts),
    )
    .with_readers(Arc::new(move || backend));
    let request = crate::store_reads::StoreReadRequest::AuthorizationOwnership;
    let expected = owner(actor.store_read(&request).await);
    let before = actor.session.next_seq();
    actor.restart_admitting = true;
    assert_eq!(owner(actor.store_read(&request).await), expected);
    assert_eq!(
        actor.session.next_seq(),
        before,
        "authorization must not flush or append"
    );
    assert!(matches!(
        actor
            .store_read(&crate::store_reads::StoreReadRequest::Head)
            .await,
        crate::store_reads::StoreReadOutcome::Refused(_)
    ));
}

/// A send on an idle session is answered `active` once its run's start is in the session, and
/// the run, written through the actor, finishes there. A second send then runs on the same
/// session, after the first.
#[tokio::test]
async fn a_send_on_an_idle_session_runs_through_the_actor() {
    let (commands, served, _) = actor(executor(
        vec![text_step("a1", "hello"), text_step("a2", "again")],
        None,
    ))
    .await;
    assert_eq!(
        send(&commands, "r1", "first").await,
        SendOutcome::Active {
            run_id: RunId("r1".into()),
            delivered: Some(turn_receipt(&RunId("r1".into()))),
        }
    );
    idle(&commands).await;
    assert!(matches!(
        send(&commands, "r2", "second").await,
        SendOutcome::Active { .. }
    ));
    idle(&commands).await;
    drop(commands);
    let session = served.await.unwrap();
    assert_eq!(texts(&session).await, ["first", "hello", "second", "again"]);
    let run = session.operations().run.as_ref().expect("the session ran");
    assert_eq!(run.start.as_ref().unwrap().run_id, "r2");
    assert_eq!(
        run.finished,
        Some(broca_protocol::RunFinishReason::Completed)
    );
}

/// A send the shared admission rules refuse is answered with the refusal, and nothing is
/// written: a zero step limit is refused before the run's start.
#[tokio::test]
async fn a_refused_send_writes_nothing() {
    let (commands, served, _) = actor(executor(vec![], None)).await;
    let (reply, answer) = oneshot::channel();
    let mut refused = request("first");
    refused.stop_when = vec![StopCondition::StepCount { n: 0 }];
    commands
        .send(LineageCmd::Send {
            send: crate::session_cmd::ActorSend {
                opening_agent_id: None,
                list_wait: Default::default(),
                session_class: None,
                retention: None,
                stop_sequences_named: false,
                conversation_key: None,
                title: None,
                run_id: Some(RunId("r1".into())),
                request: Box::new(refused),
                kind: RunKind::FreshOrResume,
                key: SendKey::Minted,
                skip_materialization: false,
                delivery: broca_protocol::Delivery::Queue,
                plan: None,
                order: None,
            },
            reply,
        })
        .unwrap();
    // The refusal is permanent: resending the same request cannot change the result.
    match answer.await.unwrap() {
        SendOutcome::ClassifiedError { reason, class } => {
            assert!(reason.contains("step_count"), "{reason}");
            assert_eq!(class, broca_protocol::ErrorClass::Permanent);
        }
        other => panic!("expected the refusal: {other:?}"),
    }
    assert_eq!(status(&commands).await, LineageStatus::Idle);
    drop(commands);
    let session = served.await.unwrap();
    assert!(session.operations().run.is_none(), "nothing was written");
    assert!(session.conversation().messages.is_empty());
}

/// A retained creating send carries its immutable policy into the stored run start.
#[tokio::test]
async fn a_retained_send_records_its_policy() {
    let (commands, served, _) = actor(executor(vec![text_step("a1", "hello")], None)).await;
    let (reply, answer) = oneshot::channel();
    commands
        .send(LineageCmd::Send {
            send: crate::session_cmd::ActorSend {
                opening_agent_id: None,
                list_wait: Default::default(),
                session_class: None,
                retention: Some(3_600),
                stop_sequences_named: false,
                conversation_key: None,
                title: None,
                run_id: Some(RunId("r1".into())),
                request: Box::new(request("first")),
                kind: RunKind::FreshOrResume,
                key: SendKey::Minted,
                skip_materialization: false,
                delivery: broca_protocol::Delivery::Queue,
                plan: None,
                order: None,
            },
            reply,
        })
        .unwrap();
    assert!(matches!(answer.await.unwrap(), SendOutcome::Active { .. }));
    idle(&commands).await;
    drop(commands);
    let session = served.await.unwrap();
    assert_eq!(
        session
            .operations()
            .owner
            .first_start
            .as_ref()
            .unwrap()
            .retention_secs,
        Some(3600)
    );
}

/// A send attaching an upload to an actor that can't read uploads is refused before anything is
/// written; it is never run with its attachment dropped.
#[tokio::test]
async fn a_send_attaching_an_upload_without_upload_staging_is_refused() {
    let (commands, served, _) = actor(executor(vec![text_step("a1", "never sent")], None)).await;
    let mut attaching = request("look");
    attaching.content =
        serde_json::from_value(serde_json::json!([{"type": "upload", "upload_id": "u1"}])).unwrap();
    let outcome = send_with(&commands, "r1", attaching, SendKey::Minted).await;
    let SendOutcome::Error(message) = &outcome else {
        panic!("the send is refused: {outcome:?}");
    };
    assert!(
        message.contains("upload staging is unavailable"),
        "{message}"
    );
    drop(commands);
    let session = served.await.unwrap();
    assert!(session.operations().run.is_none(), "nothing was written");
    assert!(session.conversation().messages.is_empty());
}

/// A cancel at the step boundary is durable before its reply. The run, whose first model call is
/// in flight, finishes that step and its tool call, and then ends cancelled at the boundary
/// instead of sending its next step.
#[tokio::test]
async fn a_boundary_cancel_is_durable_and_ends_the_run_at_its_boundary() {
    let gate = Arc::new(Notify::new());
    let (commands, served, _) = actor(executor(
        vec![read_step("a1"), text_step("a2", "never sent")],
        Some(Arc::clone(&gate)),
    ))
    .await;
    assert!(matches!(
        send(&commands, "r1", "first").await,
        SendOutcome::Active { .. }
    ));
    let (reply, answer) = oneshot::channel();
    commands
        .send(LineageCmd::Cancel {
            run_id: RunId("r1".into()),
            at: broca_records::record::RunCancelAt::StepBoundary,
            reply,
        })
        .unwrap();
    assert_eq!(answer.await.unwrap(), CancelOutcome::Ack);
    gate.notify_one();
    idle(&commands).await;
    drop(commands);
    let session = served.await.unwrap();
    let run = session.operations().run.as_ref().unwrap();
    assert_eq!(
        run.finished,
        Some(broca_protocol::RunFinishReason::Cancelled)
    );
    assert_eq!(run.completed_steps, 1, "the step in flight finished");
    // The input, the step's tool call and its result: the next step was never sent.
    assert_eq!(session.conversation().messages.len(), 3);
    let records = session.open_log_records().await.unwrap();
    assert!(records
        .iter()
        .any(|(_, record)| matches!(record, Record::CancelRequest(_))));
}

/// A cancel sent right behind the send that starts a run waits until the run's start is durable,
/// so the cancel request lands after the start it names, never before it.
#[tokio::test]
async fn a_cancel_behind_a_send_lands_after_the_runs_start() {
    let gate = Arc::new(Notify::new());
    let (commands, served, _) = actor(executor(
        vec![read_step("a1"), text_step("a2", "never sent")],
        Some(Arc::clone(&gate)),
    ))
    .await;
    let (reply, sent) = oneshot::channel();
    commands
        .send(LineageCmd::Send {
            send: crate::session_cmd::ActorSend {
                opening_agent_id: None,
                list_wait: Default::default(),
                session_class: None,
                retention: None,
                stop_sequences_named: false,
                conversation_key: None,
                title: None,
                run_id: Some(RunId("r1".into())),
                request: Box::new(request("first")),
                kind: RunKind::FreshOrResume,
                key: SendKey::Minted,
                skip_materialization: false,
                delivery: broca_protocol::Delivery::Queue,
                plan: None,
                order: None,
            },
            reply,
        })
        .unwrap();
    let (reply, cancelled) = oneshot::channel();
    commands
        .send(LineageCmd::Cancel {
            run_id: RunId("r1".into()),
            at: broca_records::record::RunCancelAt::StepBoundary,
            reply,
        })
        .unwrap();
    assert!(matches!(sent.await.unwrap(), SendOutcome::Active { .. }));
    assert_eq!(cancelled.await.unwrap(), CancelOutcome::Ack);
    gate.notify_one();
    idle(&commands).await;
    drop(commands);
    let session = served.await.unwrap();
    let records = session.open_log_records().await.unwrap();
    let seq = |wanted: fn(&Record) -> bool| {
        records
            .iter()
            .find(|(_, record)| wanted(record))
            .map(|(seq, _)| *seq)
            .expect("the record is in the log")
    };
    let start = seq(|record| matches!(record, Record::RunStart(_)));
    let cancel = seq(|record| matches!(record, Record::CancelRequest(_)));
    assert!(
        cancel > start,
        "the cancel ({cancel}) follows the start ({start})"
    );
}

/// A cancel for a run the session isn't running is answered `not active`, writing nothing.
#[tokio::test]
async fn a_cancel_with_no_active_run_is_not_active() {
    let (commands, served, _) = actor(executor(vec![], None)).await;
    let (reply, answer) = oneshot::channel();
    commands
        .send(LineageCmd::Cancel {
            run_id: RunId("r1".into()),
            at: broca_records::record::RunCancelAt::Now,
            reply,
        })
        .unwrap();
    assert_eq!(answer.await.unwrap(), CancelOutcome::NotActive);
    drop(commands);
    let session = served.await.unwrap();
    assert!(!session
        .open_log_records()
        .await
        .unwrap()
        .iter()
        .any(|(_, record)| matches!(record, Record::CancelRequest(_))));
}

/// Commands the actor doesn't serve yet are refused by name.
#[tokio::test]
async fn an_unserved_command_is_refused_by_name() {
    let (commands, _served, _) = actor(executor(vec![], None)).await;
    let (reply, answer) = oneshot::channel();
    commands
        .send(LineageCmd::RepairRetention { reply })
        .unwrap();
    assert_eq!(
        answer.await.unwrap(),
        Err("retention repair is not served yet for a session kept in the new storage".into())
    );
}

/// A keyed send's run records its key and its payload's identity digest. A retry with the same
/// payload is answered from that run, here finished, and writes nothing.
#[tokio::test]
async fn a_keyed_retry_is_answered_from_the_run_it_started() {
    let (commands, served, _) = actor(executor(vec![text_step("a1", "hello")], None)).await;
    assert!(matches!(
        keyed(&commands, "k1", "first").await,
        SendOutcome::Active { .. }
    ));
    idle(&commands).await;
    assert_eq!(keyed(&commands, "k1", "first").await, finished("r-k1"));
    drop(commands);
    let session = served.await.unwrap();
    let start = session
        .operations()
        .run
        .as_ref()
        .unwrap()
        .start
        .clone()
        .unwrap();
    assert_eq!(start.send_id.as_deref(), Some("k1"));
    assert_eq!(
        start.request_identity_digest,
        Some(broca_core::send_identity_digest_with_conversation_key(
            &request("first"),
            broca_protocol::Delivery::Queue,
            None,
        ))
    );
    assert_eq!(
        texts(&session).await,
        ["first", "hello"],
        "the retry ran nothing"
    );
    assert_eq!(starts(&session).await, 1);
}

/// A retry whose payload differs from the send its key started is refused naming the field that
/// differs, and writes nothing.
#[tokio::test]
async fn a_retry_with_another_payload_is_refused_naming_what_differs() {
    let (commands, served, _) = actor(executor(vec![text_step("a1", "hello")], None)).await;
    assert!(matches!(
        keyed(&commands, "k1", "first").await,
        SendOutcome::Active { .. }
    ));
    idle(&commands).await;
    assert_eq!(
        keyed(&commands, "k1", "changed").await,
        SendOutcome::SendIdReuse { differing: "input" }
    );
    drop(commands);
    let session = served.await.unwrap();
    assert_eq!(texts(&session).await, ["first", "hello"]);
    assert_eq!(
        starts(&session).await,
        1,
        "the refused retry started nothing"
    );
}

/// A retry of the run the session is running is answered `active`, and once that run ends, with
/// how it ended.
#[tokio::test]
async fn a_retry_of_the_running_run_is_active_until_it_ends() {
    let gate = Arc::new(Notify::new());
    let (commands, served, _) = actor(executor(
        vec![text_step("a1", "hello")],
        Some(Arc::clone(&gate)),
    ))
    .await;
    let active = SendOutcome::Active {
        run_id: RunId("r-k1".into()),
        delivered: Some(turn_receipt(&RunId("r-k1".into()))),
    };
    assert_eq!(keyed(&commands, "k1", "first").await, active);
    assert_eq!(keyed(&commands, "k1", "first").await, active);
    gate.notify_one();
    idle(&commands).await;
    assert_eq!(keyed(&commands, "k1", "first").await, finished("r-k1"));
    drop(commands);
    assert_eq!(texts(&served.await.unwrap()).await, ["first", "hello"]);
}

/// A retry of a run that is no longer the session's latest is answered from that run's own end,
/// found by its run id.
#[tokio::test]
async fn a_retry_of_an_earlier_run_is_answered_from_its_end() {
    let (commands, served, _) = actor(executor(
        vec![text_step("a1", "hello"), text_step("a2", "again")],
        None,
    ))
    .await;
    assert!(matches!(
        keyed(&commands, "k1", "first").await,
        SendOutcome::Active { .. }
    ));
    idle(&commands).await;
    assert!(matches!(
        send(&commands, "r2", "second").await,
        SendOutcome::Active { .. }
    ));
    idle(&commands).await;
    assert_eq!(keyed(&commands, "k1", "first").await, finished("r-k1"));
    drop(commands);
    let session = served.await.unwrap();
    assert_eq!(texts(&session).await, ["first", "hello", "second", "again"]);
}

/// A run paused for sign-in owns the session: a new send is refused naming it and starts
/// nothing. A retry of its own send resumes it as the same run, which then answers, and no
/// second run starts.
#[tokio::test]
async fn a_sign_in_pause_resumes_on_its_retry() {
    for refuse in [false, true] {
        let (commands, served, _) = actor(executor(
            vec![auth_failure(), text_step("a1", "hello")],
            None,
        ))
        .await;
        let mut first = request("first");
        first.refuse_spend_limit = refuse;
        let key = SendKey::SendId("k1".into());
        assert!(matches!(
            send_with(&commands, "r-k1", first.clone(), key.clone()).await,
            SendOutcome::Active { .. }
        ));
        idle(&commands).await;
        assert_eq!(
            send(&commands, "r2", "second").await,
            SendOutcome::RunPaused {
                run_id: RunId("r-k1".into()),
                reason: broca_protocol::PauseReason::AuthRequired,
            }
        );
        assert_eq!(
            send_with(&commands, "r-k1", first, key).await,
            SendOutcome::Active {
                run_id: RunId("r-k1".into()),
                delivered: Some(turn_receipt(&RunId("r-k1".into()))),
            }
        );
        idle(&commands).await;
        drop(commands);
        let session = served.await.unwrap();
        let run = session.operations().run.as_ref().unwrap();
        assert_eq!(run.run_id, "r-k1");
        assert_eq!(run.paused, None);
        assert_eq!(
            run.start.as_ref().unwrap().refuse_spend_limit,
            refuse.then_some(true)
        );
        assert_eq!(
            run.finished,
            Some(broca_protocol::RunFinishReason::Completed)
        );
        assert_eq!(texts(&session).await, ["first", "hello"]);
        assert_eq!(
            starts(&session).await,
            1,
            "the resume started no second run"
        );
    }
}

/// A send joining or retrying a running run cannot change that run's routing decision.
#[tokio::test]
async fn a_running_runs_routing_decision_is_fixed() {
    let gate = Arc::new(Notify::new());
    let (commands, served, _) = actor(executor(
        vec![text_step("a1", "hello")],
        Some(Arc::clone(&gate)),
    ))
    .await;
    let mut first = request("first");
    first.route_decision_id = Some("decision-1".into());
    assert!(matches!(
        send_with(&commands, "r-k1", first, SendKey::SendId("k1".into())).await,
        SendOutcome::Active { .. }
    ));
    let mut other = request("first");
    other.route_decision_id = Some("decision-2".into());
    assert_eq!(
        send_with(
            &commands,
            "r-k1",
            other.clone(),
            SendKey::SendId("k1".into())
        )
        .await,
        SendOutcome::RouteDecisionFixed
    );
    other.tools = None;
    assert_eq!(
        send_as(
            &commands,
            "r2",
            other.clone(),
            SendKey::Minted,
            broca_protocol::Delivery::Steer,
        )
        .await,
        SendOutcome::RouteDecisionFixed
    );
    assert_eq!(
        send_ordered(&commands, "r3", other, &["steer", "idle_start"], None)
            .await
            .unwrap(),
        SendOutcome::RouteDecisionFixed
    );
    gate.notify_one();
    idle(&commands).await;
    drop(commands);
    assert_eq!(texts(&served.await.unwrap()).await, ["first", "hello"]);
}

#[tokio::test]
async fn a_queued_send_freezes_its_own_routing_decision() {
    assert_queued_routing_decisions(None).await;
}

#[tokio::test]
async fn an_idle_start_only_send_freezes_its_own_routing_decision() {
    assert_queued_routing_decisions(Some(&["idle_start"])).await;
}

async fn assert_queued_routing_decisions(modes: Option<&[&str]>) {
    let gate = Arc::new(Notify::new());
    let hold = Arc::new(Hold::default());
    let mut executor = executor(
        vec![text_step("a1", "hello"), text_step("a2", "again")],
        Some(Arc::clone(&gate)),
    );
    executor.provider.hold = Some(Arc::clone(&hold));
    let (commands, served, _) = actor(executor).await;
    let mut first = request("first");
    first.route_decision_id = Some("decision-1".into());
    assert!(matches!(
        send_with(&commands, "r1", first, SendKey::Minted).await,
        SendOutcome::Active { .. }
    ));
    broca_test_support::wait_for("the first model call", hold.reached.notified(), || {
        format!("actor finished: {}", served.is_finished())
    })
    .await;

    let mut second = untooled("second");
    second.route_decision_id = Some("decision-2".into());
    let outcome = match modes {
        Some(modes) => send_ordered(&commands, "r2", second, modes, None)
            .await
            .unwrap(),
        None => send_with(&commands, "r2", second, SendKey::Minted).await,
    };
    assert_eq!(
        outcome,
        SendOutcome::Pending {
            submission_id: broca_protocol::SubmissionId("sub-r2".into()),
            send_awaits: None,
        }
    );
    gate.notify_one();
    broca_test_support::wait_for(
        "the queued run's model call",
        hold.reached.notified(),
        || format!("actor finished: {}", served.is_finished()),
    )
    .await;
    gate.notify_one();
    idle(&commands).await;
    drop(commands);

    let session = served.await.unwrap();
    assert_eq!(texts(&session).await, ["first", "hello", "second", "again"]);
    assert!(session.operations().queue.is_empty());
    let decisions: Vec<_> = session
        .open_log_records()
        .await
        .unwrap()
        .into_iter()
        .filter_map(|(_, record)| match record {
            Record::RunStart(start) => Some((start.run_id, start.route_decision_id)),
            _ => None,
        })
        .collect();
    assert_eq!(
        decisions,
        [
            ("r1".into(), Some("decision-1".into())),
            ("r2".into(), Some("decision-2".into())),
        ]
    );
}

/// A send while a run runs is queued durably, answered `pending`, and starts when that run ends,
/// consuming its queued send. The actor starts the drained run before it reads its next command,
/// so the session reads idle only once both runs ended.
#[tokio::test]
async fn a_queued_send_runs_when_the_run_before_it_ends() {
    let gate = Arc::new(Notify::new());
    let (commands, served, _) = actor(executor(
        vec![text_step("a1", "hello"), text_step("a2", "again")],
        Some(Arc::clone(&gate)),
    ))
    .await;
    assert!(matches!(
        send(&commands, "r1", "first").await,
        SendOutcome::Active { .. }
    ));
    assert_eq!(
        send(&commands, "r2", "second").await,
        SendOutcome::Pending {
            submission_id: broca_protocol::SubmissionId("sub-r2".into()),
            send_awaits: None,
        }
    );
    gate.notify_one();
    gate.notify_one();
    idle(&commands).await;
    drop(commands);
    let session = served.await.unwrap();
    assert_eq!(texts(&session).await, ["first", "hello", "second", "again"]);
    let start = session
        .operations()
        .run
        .as_ref()
        .and_then(|run| run.start.as_ref())
        .unwrap();
    assert_eq!(start.run_id, "r2");
    assert_eq!(start.submission_id.as_deref(), Some("sub-r2"));
    assert!(session.operations().queue.is_empty());
}

/// A queued send whose run admission refuses ends with a retraction carrying the refusal, and
/// the send behind it still runs.
#[tokio::test]
async fn a_refused_queued_send_ends_and_the_next_one_runs() {
    let refusals = broca_test_support::LogCapture::observe(|event| {
        event.target == "session.send"
            && event.fields.get("submission_id").map(String::as_str) == Some("sub-r2")
    });
    let gate = Arc::new(Notify::new());
    let (commands, served, _) = actor(executor(
        vec![text_step("a1", "hello"), text_step("a2", "again")],
        Some(Arc::clone(&gate)),
    ))
    .await;
    assert!(matches!(
        send(&commands, "r1", "first").await,
        SendOutcome::Active { .. }
    ));
    let mut refused = request("refused");
    refused.stop_when = vec![StopCondition::StepCount { n: 0 }];
    assert!(matches!(
        send_with(&commands, "r2", refused, SendKey::Minted).await,
        SendOutcome::Pending { .. }
    ));
    assert!(matches!(
        send(&commands, "r3", "third").await,
        SendOutcome::Pending { .. }
    ));
    gate.notify_one();
    gate.notify_one();
    idle(&commands).await;
    drop(commands);
    let session = served.await.unwrap();
    assert_eq!(texts(&session).await, ["first", "hello", "third", "again"]);
    let records = session.open_log_records().await.unwrap();
    let failure = records
        .iter()
        .find_map(|(_, record)| match record {
            Record::Retraction(retraction) if retraction.submission_id == "sub-r2" => {
                retraction.failure.clone()
            }
            _ => None,
        })
        .expect("the refused send's retraction carries its refusal");
    assert_eq!(failure["run_id"], "r2");
    assert!(session.operations().queue.is_empty());
    // Only a send refused because its model list may not be used ends undelivered.
    for (_, record) in &records {
        if let Record::Retraction(retraction) = record {
            assert!(retraction.ended.is_none());
        }
    }
    // Its sender heard `pending`, so the log names the send that ran nothing.
    let logged = refusals.events();
    assert_eq!(logged.len(), 1, "{logged:?}");
    assert_eq!(
        logged[0].message(),
        "queued send ended refused at its run's start"
    );
    assert_eq!(logged[0].fields["run_id"], "r2");
}

#[tokio::test]
async fn refusals_answered_as_transient_match_it_for_queued_sends() {
    async fn refused(error: RunError) -> (serde_json::Value, serde_json::Value) {
        let reached = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let mut executor = executor(vec![], None);
        executor.admission_error = Some(error);
        executor.drain_gate = Some((Arc::clone(&reached), Arc::clone(&release)));
        let parts = SharedParts::new(Box::new(MemoryParts::default()));
        let (commands, served, _) = actor_with(executor, parts.clone()).await;
        let mut answer = send_idle_start(&commands, "r1", untooled("first"), None);
        broca_test_support::wait_for("queued run reached admission", reached.notified(), || {
            format!("actor finished: {}", served.is_finished())
        })
        .await;
        assert_eq!(answer.try_recv(), Err(oneshot::error::TryRecvError::Empty));
        release.notify_one();
        assert_eq!(
            answer.await.unwrap(),
            SendOutcome::Pending {
                submission_id: broca_protocol::SubmissionId("sub-r1".into()),
                send_awaits: None,
            }
        );
        drop(commands);
        let session = served.await.unwrap();
        assert!(session.operations().queue.is_empty());
        let records = session.open_log_records().await.unwrap();
        let send_records: Vec<_> = records
            .iter()
            .map(|(_, record)| record)
            .filter(|record| !matches!(record, Record::WriterOpened(_)))
            .collect();
        let [Record::DeliveryOrdered(_), Record::QueuedSend(_), Record::Retraction(retraction)] =
            send_records.as_slice()
        else {
            let names: Vec<_> = send_records.iter().map(|record| record.name()).collect();
            panic!("expected only the ordered send and its retraction: {names:?}");
        };
        assert_eq!(retraction.submission_id, "sub-r1");
        let failure = retraction.failure.clone().expect("admission failure");
        let reader = crate::store_status::Reader {
            labels: Default::default(),
            parts: &parts,
            live: false,
            settled: None,
            session_name: ADDR,
            live_step: None,
        };
        let status = reader
            .run_status_reply(&session, &RunId("r1".into()))
            .await
            .unwrap();
        (failure, serde_json::to_value(status).unwrap())
    }

    let text = "vault credential lookup failed";
    let (failure, status) = refused(RunError::WaitingCantHelp(text.into())).await;
    // These two leave the send queued at first, so what it ends with is read from the mapping that
    // all three share.
    for waits in [
        RunError::Transient(text.into()),
        RunError::VaultReloadRefused(text.into()),
    ] {
        let (error, _) = crate::serve::admission_refusal::queued_admission_error(waits);
        assert_eq!(failure["error"], serde_json::to_value(error).unwrap());
    }
    assert_eq!(
        failure,
        serde_json::json!({
            "run_id": "r1",
            "error": {
                "class": "transient",
                "provider_code": "transient",
                "message": crate::serve::ServeError::Transient(
                    crate::serve::RUN_ADMISSION_RETRY.into()
                ).to_string(),
            },
        })
    );
    assert_eq!(status["state"], "error");
    assert_eq!(status["error"], failure["error"]);
}

#[tokio::test]
async fn refusals_answered_as_transient_match_it_for_direct_sends() {
    async fn refused(error: RunError) -> SendOutcome {
        let mut executor = executor(vec![], None);
        executor.admission_error = Some(error);
        let (commands, served, _) = actor(executor).await;
        let outcome = send(&commands, "r1", "first").await;
        drop(commands);
        let session = served.await.unwrap();
        assert_eq!(starts(&session).await, 0);
        outcome
    }

    let text = "vault credential lookup failed";
    let transient = refused(RunError::Transient(text.into())).await;
    let reload = refused(RunError::VaultReloadRefused(text.into())).await;
    assert_eq!(reload, transient);
    let lasting = refused(RunError::WaitingCantHelp(text.into())).await;
    assert_eq!(lasting, transient);
    assert_eq!(
        reload,
        SendOutcome::Transient(crate::serve::RUN_ADMISSION_RETRY.into())
    );
}

/// A run start decodes with the model list's trust id and without one. The id stays beside the
/// run's render config, which reads the same either way.
#[tokio::test]
async fn a_run_start_reads_its_trust_id_beside_its_render_config() {
    let parts = SharedParts::new(Box::new(MemoryParts::default()));
    let (commands, served, _) = actor_with(
        executor(vec![text_step("a1", "hello")], None),
        parts.clone(),
    )
    .await;
    assert!(matches!(
        send(&commands, "r1", "first").await,
        SendOutcome::Active { .. }
    ));
    idle(&commands).await;
    drop(commands);
    let session = served.await.unwrap();
    let old = session
        .open_log_records()
        .await
        .unwrap()
        .into_iter()
        .find_map(|(_, record)| match record {
            Record::RunStart(start) => Some(*start),
            _ => None,
        })
        .unwrap();
    let mut new = old.clone();
    new.run_choices.as_mut().unwrap()["config"]["trust_id"] = serde_json::json!("list-a");
    let config = |start: &broca_session_store::record::RunStart| {
        let record = Record::RunStart(Box::new(start.clone()));
        let Record::RunStart(read) = Record::decode(64, &record.encode_body()).unwrap() else {
            unreachable!("a run start decodes as one")
        };
        broca_session_loop::run::run_config_of_start(&read, &parts).unwrap()
    };
    let (old, new) = (config(&old), config(&new));
    assert_eq!(old.trust_id, None);
    assert_eq!(new.trust_id.as_deref(), Some("list-a"));
    assert_eq!(new.frozen_render_config, old.frozen_render_config);
    assert_eq!(
        broca_records::record::RunConfig {
            trust_id: None,
            ..new
        },
        old
    );
}

/// A steer while a run runs joins it: it is answered `active` naming that run, and the run places
/// it at its next step boundary, taking one more step to answer it.
#[tokio::test]
async fn a_steer_joins_the_running_run() {
    let gate = Arc::new(Notify::new());
    let (commands, served, _) = actor(executor(
        vec![text_step("a1", "hello"), text_step("a2", "again")],
        Some(Arc::clone(&gate)),
    ))
    .await;
    assert!(matches!(
        send(&commands, "r1", "first").await,
        SendOutcome::Active { .. }
    ));
    assert_eq!(
        send_as(
            &commands,
            "s1",
            request("steered"),
            SendKey::Minted,
            broca_protocol::Delivery::Steer
        )
        .await,
        SendOutcome::Active {
            run_id: RunId("r1".into()),
            delivered: None
        }
    );
    gate.notify_one();
    gate.notify_one();
    idle(&commands).await;
    drop(commands);
    let session = served.await.unwrap();
    assert_eq!(
        texts(&session).await,
        ["first", "hello", "steered", "again"]
    );
    assert_eq!(starts(&session).await, 1, "the steer joined the run");
    let run = session.operations().run.as_ref().unwrap();
    assert_eq!(run.completed_steps, 2);
}

/// A steer naming a setting the running run froze otherwise is refused naming it, and writes
/// nothing.
#[tokio::test]
async fn a_steer_with_another_model_is_refused_naming_it() {
    let gate = Arc::new(Notify::new());
    let (commands, served, _) = actor(executor(
        vec![text_step("a1", "hello")],
        Some(Arc::clone(&gate)),
    ))
    .await;
    assert!(matches!(
        send(&commands, "r1", "first").await,
        SendOutcome::Active { .. }
    ));
    let mut other = request("steered");
    other.model = broca_protocol::request::ModelHandle::new("stub", "another");
    assert_eq!(
        send_as(
            &commands,
            "s1",
            other,
            SendKey::Minted,
            broca_protocol::Delivery::Steer
        )
        .await,
        SendOutcome::SteerSettingsConflict { field: "model" }
    );
    gate.notify_one();
    idle(&commands).await;
    drop(commands);
    let session = served.await.unwrap();
    assert_eq!(texts(&session).await, ["first", "hello"]);
    assert!(!session
        .open_log_records()
        .await
        .unwrap()
        .iter()
        .any(|(_, record)| matches!(record, Record::Steer(_))));
}

pub(super) async fn retract(
    commands: &mpsc::UnboundedSender<LineageCmd>,
    submission_id: &str,
) -> crate::actor::RetractOutcome {
    let (reply, answer) = oneshot::channel();
    commands
        .send(LineageCmd::Retract {
            submission_id: broca_protocol::SubmissionId(submission_id.into()),
            reply,
        })
        .unwrap();
    answer.await.unwrap()
}

/// A queued send can be retracted before it runs: its retraction is durable, a second one finds
/// nothing pending, and the send never runs. Once a send's run started, retracting it is too
/// late.
#[tokio::test]
async fn a_queued_send_is_retracted_before_it_runs() {
    use crate::actor::RetractOutcome;
    let gate = Arc::new(Notify::new());
    let (commands, served, _) = actor(executor(
        vec![text_step("a1", "hello"), text_step("a2", "again")],
        Some(Arc::clone(&gate)),
    ))
    .await;
    assert!(matches!(
        send(&commands, "r1", "first").await,
        SendOutcome::Active { .. }
    ));
    for (run, text) in [("r2", "withdrawn"), ("r3", "third")] {
        assert!(matches!(
            send(&commands, run, text).await,
            SendOutcome::Pending { .. }
        ));
    }
    assert_eq!(
        retract(&commands, "sub-r2").await,
        RetractOutcome::Retracted
    );
    assert_eq!(
        retract(&commands, "sub-r2").await,
        RetractOutcome::NotPending
    );
    gate.notify_one();
    gate.notify_one();
    idle(&commands).await;
    assert_eq!(
        retract(&commands, "sub-r3").await,
        RetractOutcome::AlreadyStarted
    );
    drop(commands);
    let session = served.await.unwrap();
    assert_eq!(texts(&session).await, ["first", "hello", "third", "again"]);
    let records = session.open_log_records().await.unwrap();
    assert!(records.iter().any(|(_, record)| matches!(
        record,
        Record::Retraction(retraction)
            if retraction.submission_id == "sub-r2" && retraction.failure.is_none()
    )));
}

/// Commands wait until a drained run's start is durable, as they wait for a sender's own run:
/// a retraction sent while the drain has started the queued send's run, but before that run's
/// start is written, is answered after the start, as too late. Answered earlier, it would write
/// a retraction for a send whose run then starts anyway.
#[tokio::test]
async fn a_retraction_waits_for_a_drained_runs_start() {
    use crate::actor::RetractOutcome;
    let gate = Arc::new(Notify::new());
    let reached = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let mut gated = executor(
        vec![text_step("a1", "hello"), text_step("a2", "again")],
        Some(Arc::clone(&gate)),
    );
    gated.drain_gate = Some((Arc::clone(&reached), Arc::clone(&release)));
    let (commands, served, _) = actor(gated).await;
    assert!(matches!(
        send(&commands, "r1", "first").await,
        SendOutcome::Active { .. }
    ));
    assert!(matches!(
        send(&commands, "r2", "queued").await,
        SendOutcome::Pending { .. }
    ));
    gate.notify_one();
    reached.notified().await;
    let (reply, answer) = oneshot::channel();
    commands
        .send(LineageCmd::Retract {
            submission_id: broca_protocol::SubmissionId("sub-r2".into()),
            reply,
        })
        .unwrap();
    // Time for an actor that took commands now to answer, before the run may write its start.
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    release.notify_one();
    gate.notify_one();
    assert_eq!(answer.await.unwrap(), RetractOutcome::AlreadyStarted);
    idle(&commands).await;
    drop(commands);
    let session = served.await.unwrap();
    assert_eq!(texts(&session).await, ["first", "hello", "queued", "again"]);
}

/// A run whose start can't be written never started, though the session folds a batch before
/// writing it: its sender hears the failure, never `active`, and the session stays poisoned.
/// Told `active`, the caller would hold a run id no reopened session can find.
#[tokio::test]
async fn a_send_whose_start_write_fails_is_never_answered_active() {
    let (commands, served, backend) = actor(executor(vec![text_step("a1", "hello")], None)).await;
    // Let the first two writes save the session's requirements for a reader that knows service
    // levels and cycle guidance. Fail the following log append, which contains RunStart.
    assert_eq!(status(&commands).await, LineageStatus::Idle);
    backend.crash_after(Some(2));
    let outcome = send(&commands, "r1", "first").await;
    assert!(
        matches!(&outcome, SendOutcome::Transient(text) if text == "broca could not save your message. Try again."),
        "{outcome:?}"
    );
    drop(commands);
    let session = served.await.unwrap();
    assert!(session.poisoned());
    backend.crash_after(None);
    let reopened = Session::load(backend, SessionAddr(ADDR.into()), &triple(), &deployment())
        .await
        .unwrap();
    assert_eq!(starts(&reopened).await, 0);
}

/// A process that crashed while `r1` ran (its first model call in flight) and with `r2` queued
/// behind it: the actor's task is dropped without ending the run, as a killed process leaves
/// it. Returns the backend holding the session and its setup parts store.
async fn crashed_with_a_queued_send() -> (&'static MemoryBackend, SharedParts) {
    let parts = SharedParts::new(Box::new(MemoryParts::default()));
    let never = Arc::new(Notify::new());
    let (commands, served, backend) =
        actor_with(executor(Vec::new(), Some(never)), parts.clone()).await;
    assert!(matches!(
        send(&commands, "r1", "first").await,
        SendOutcome::Active { .. }
    ));
    assert!(matches!(
        send(&commands, "r2", "second").await,
        SendOutcome::Pending { .. }
    ));
    served.abort();
    let _ = served.await;
    (backend, parts)
}

/// The records a reopened session appended, from the writer's barrier on.
async fn appended_after_reopen(session: &Session<&'static MemoryBackend>) -> Vec<Record> {
    let records = session.open_log_records().await.unwrap();
    let opened = records
        .iter()
        .rposition(|(_, record)| matches!(record, Record::WriterOpened(_)))
        .expect("the reopened writer's barrier");
    records[opened + 1..]
        .iter()
        .map(|(_, record)| record.clone())
        .collect()
}

/// A run a crashed process left running mid model step is sealed when the session opens: no
/// model call is made, and with no call of its step dispatched the seal pauses it for the
/// restart, as it pauses a run a graceful stop cuts. The send queued behind it waits behind the
/// pause. An actor with no registry never counts restart resumes as ready, so nothing more
/// runs here; the restart-cut tests continue such runs through the module's registry.
#[tokio::test]
async fn a_crashed_run_pauses_for_the_restart_on_open_and_holds_the_queue() {
    let (backend, parts) = crashed_with_a_queued_send().await;
    let executor = Arc::new(executor(vec![text_step("a2", "again")], None));
    let (commands, served) = reopen(backend, Arc::clone(&executor), &parts).await;
    idle(&commands).await;
    drop(commands);
    let session = served.await.unwrap();
    let appended: Vec<_> = appended_after_reopen(&session)
        .await
        .into_iter()
        .filter(|record| {
            matches!(
                record,
                Record::RunEnd(_) | Record::Pause(_) | Record::Resumed(_)
            )
        })
        .collect();
    assert!(
        matches!(
            &appended[..],
            [Record::Resumed(resumed), Record::Pause(pause)]
                if resumed.run_id == "r1"
                    && resumed.redone.is_empty()
                    && pause.run_id == "r1"
                    && pause.reason == broca_protocol::PauseReason::Restart
                    && pause.error.is_none()
        ),
        "{appended:?}"
    );
    assert!(executor.provider.inner.calls().is_empty());
    assert_eq!(session.operations().queue.len(), 1, "r2 stays queued");
    assert_eq!(texts(&session).await, ["first"]);
}

/// A run left running with a boundary cancel pending resumes when the session opens, so the
/// cancel ends it at its next boundary. The send queued behind it then runs.
#[tokio::test]
async fn a_running_run_with_a_cancel_pending_resumes_to_its_cancel_on_open() {
    let parts = SharedParts::new(Box::new(MemoryParts::default()));
    let never = Arc::new(Notify::new());
    let (commands, served, backend) =
        actor_with(executor(Vec::new(), Some(never)), parts.clone()).await;
    assert!(matches!(
        send(&commands, "r1", "first").await,
        SendOutcome::Active { .. }
    ));
    let (reply, answer) = oneshot::channel();
    commands
        .send(LineageCmd::Cancel {
            run_id: RunId("r1".into()),
            at: broca_records::record::RunCancelAt::StepBoundary,
            reply,
        })
        .unwrap();
    assert_eq!(answer.await.unwrap(), CancelOutcome::Ack);
    assert!(matches!(
        send(&commands, "r2", "second").await,
        SendOutcome::Pending { .. }
    ));
    served.abort();
    let _ = served.await;
    let executor = Arc::new(executor(
        vec![read_step("a1"), text_step("a2", "again")],
        None,
    ));
    let (commands, served) = reopen(backend, executor, &parts).await;
    idle(&commands).await;
    drop(commands);
    let session = served.await.unwrap();
    let ends: Vec<_> = appended_after_reopen(&session)
        .await
        .into_iter()
        .filter_map(|record| match record {
            Record::RunEnd(end) => Some((end.run_id, end.reason)),
            _ => None,
        })
        .collect();
    assert_eq!(
        ends,
        [
            ("r1".to_owned(), broca_protocol::RunFinishReason::Cancelled),
            ("r2".to_owned(), broca_protocol::RunFinishReason::Completed),
        ]
    );
}

/// A run paused for sign-in stays paused when the session opens: nothing is written for it,
/// and its retry still resumes it.
#[tokio::test]
async fn a_sign_in_pause_stays_paused_on_open() {
    let parts = SharedParts::new(Box::new(MemoryParts::default()));
    let (commands, served, backend) =
        actor_with(executor(vec![auth_failure()], None), parts.clone()).await;
    assert!(matches!(
        keyed(&commands, "k1", "first").await,
        SendOutcome::Active { .. }
    ));
    idle(&commands).await;
    drop(commands);
    drop(served.await.unwrap());
    let executor = Arc::new(executor(vec![text_step("a1", "hello")], None));
    let (commands, served) = reopen(backend, Arc::clone(&executor), &parts).await;
    assert_eq!(
        send(&commands, "r2", "second").await,
        SendOutcome::RunPaused {
            run_id: RunId("r-k1".into()),
            reason: broca_protocol::PauseReason::AuthRequired,
        }
    );
    assert!(executor.provider.inner.calls().is_empty());
    assert!(matches!(
        keyed(&commands, "k1", "first").await,
        SendOutcome::Active { .. }
    ));
    idle(&commands).await;
    drop(commands);
    let session = served.await.unwrap();
    assert_eq!(
        session.operations().run.as_ref().unwrap().finished,
        Some(broca_protocol::RunFinishReason::Completed)
    );
    assert_eq!(texts(&session).await, ["first", "hello"]);
}

/// A process that crashed after `r1` ended, while the drain was starting the run of `r2`,
/// which was queued behind it, before that run's start was written. Opening the session drains
/// `r2`.
#[tokio::test]
async fn a_send_left_queued_behind_an_ended_run_drains_on_open() {
    let parts = SharedParts::new(Box::new(MemoryParts::default()));
    let gate = Arc::new(Notify::new());
    let (reached, release) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
    let mut gated = executor(vec![text_step("a1", "hello")], Some(Arc::clone(&gate)));
    gated.drain_gate = Some((Arc::clone(&reached), release));
    let (commands, served, backend) = actor_with(gated, parts.clone()).await;
    assert!(matches!(
        send(&commands, "r1", "first").await,
        SendOutcome::Active { .. }
    ));
    assert!(matches!(
        send(&commands, "r2", "second").await,
        SendOutcome::Pending { .. }
    ));
    gate.notify_one();
    reached.notified().await;
    served.abort();
    let _ = served.await;
    let executor = Arc::new(executor(vec![text_step("a2", "again")], None));
    let (commands, served) = reopen(backend, executor, &parts).await;
    idle(&commands).await;
    drop(commands);
    let session = served.await.unwrap();
    let run = session.operations().run.as_ref().unwrap();
    assert_eq!(run.run_id, "r2");
    assert_eq!(
        run.finished,
        Some(broca_protocol::RunFinishReason::Completed)
    );
    assert!(session.operations().queue.is_empty());
    assert_eq!(texts(&session).await, ["first", "hello", "second", "again"]);
}

/// A queued send that can't be read back into a run, its record or its order, ends with a
/// retraction naming why, and the queue drains on past it. Left queued, it would never run, and
/// every later send would wait behind it for good, again at every open.
#[tokio::test]
async fn a_queued_send_that_cannot_be_read_back_ends_and_the_queue_drains_past_it() {
    let parts = SharedParts::new(Box::new(MemoryParts::default()));
    let (commands, served, backend) = actor_with(
        executor(vec![text_step("a1", "hello")], None),
        parts.clone(),
    )
    .await;
    assert!(matches!(
        send(&commands, "r1", "first").await,
        SendOutcome::Active { .. }
    ));
    idle(&commands).await;
    drop(commands);
    let mut session = served.await.unwrap();
    // Two sends as an older writer could have left them: one whose order doesn't decode, and
    // one whose marks don't.
    let mut unreadable = request("unreadable");
    unreadable.tools = None;
    let queued = |id: &str| {
        broca_session_loop::queue::queued_send(
            id,
            None,
            &unreadable,
            &Default::default(),
            Default::default(),
            None,
            &mut MemoryParts::default(),
        )
        .unwrap()
    };
    let mut bad_marks = queued("sub-bad-marks");
    bad_marks.message_marks = Some(serde_json::json!(42));
    session
        .append(
            &[
                Record::DeliveryOrdered(broca_session_store::record::DeliveryOrdered {
                    submission_id: "sub-bad-order".into(),
                    order: serde_json::json!("no order"),
                    sent_by: None,
                }),
                Record::QueuedSend(queued("sub-bad-order")),
                Record::QueuedSend(bad_marks),
            ],
            true,
        )
        .await
        .unwrap();
    drop(session);
    let executor = Arc::new(executor(vec![text_step("a3", "third")], None));
    let (commands, served) = reopen(backend, executor, &parts).await;
    // Nothing is left queued ahead of a new send, which runs at once.
    let outcome = send(&commands, "r3", "next").await;
    assert!(matches!(outcome, SendOutcome::Active { .. }), "{outcome:?}");
    idle(&commands).await;
    drop(commands);
    let session = served.await.unwrap();
    assert!(session.operations().queue.is_empty());
    assert_eq!(session.operations().run.as_ref().unwrap().run_id, "r3");
    let records = session.open_log_records().await.unwrap();
    for id in ["sub-bad-order", "sub-bad-marks"] {
        assert!(
            records.iter().any(|(_, record)| matches!(
                record,
                Record::Retraction(retraction)
                    if retraction.submission_id == id && retraction.failure.is_some()
            )),
            "{id} ended with its failure"
        );
    }
}

/// A fetch plan's manifest for these tests, with `plan` as the plan the caller sent: the tools
/// `read` and `edit`, and a system text.
pub(super) fn plan_manifest(
    identity: &str,
    plan: serde_json::Value,
) -> broca_records::record::PlanManifest {
    broca_records::record::PlanManifest {
        route_providers: Vec::new(),
        rich_ui: None,
        plan: broca_records::record::OpaqueJson::from_json_text(plan.to_string()).unwrap(),
        plan_identity: identity.into(),
        composition_digest: "composition".into(),
        tools: Arc::new(
            ["read", "edit"]
                .into_iter()
                .map(|name| {
                    serde_json::from_value(serde_json::json!({
                        "name": name,
                        "description": "a tool",
                        "input_schema": {"type": "object"},
                    }))
                    .unwrap()
                })
                .collect(),
        ),
        system_text: "you are a worker".into(),
        system_digest: "system".into(),
        join_version: 1,
        role_versions: Default::default(),
        fetches: vec![],
        declarations: vec![],
    }
}

/// A send carrying a plan, as the serve layer hands it over: its identity, and the manifest it
/// fetched when the session had no run. The session's caller sends it.
pub(super) async fn send_planned(
    commands: &Commands,
    run_id: &str,
    request: SubmissionRequest,
    identity: &str,
    manifest: Option<broca_records::record::PlanManifest>,
) -> SendOutcome {
    let request = commands.caller.shape(run_id, &SendKey::Minted, request);
    let (reply, answer) = oneshot::channel();
    commands
        .send(LineageCmd::Send {
            send: crate::session_cmd::ActorSend {
                opening_agent_id: None,
                list_wait: Default::default(),
                session_class: None,
                retention: None,
                stop_sequences_named: false,
                conversation_key: None,
                title: None,
                run_id: Some(RunId(run_id.into())),
                request: Box::new(request),
                kind: RunKind::FreshOrResume,
                key: SendKey::Minted,
                skip_materialization: false,
                delivery: broca_protocol::Delivery::Queue,
                plan: Some(Box::new(crate::actor::SendPlan {
                    identity: identity.into(),
                    manifest: manifest.map(Arc::new),
                    model_check: None,
                })),
                order: None,
            },
            reply,
        })
        .unwrap();
    answer.await.unwrap()
}

/// A send carrying no tools of its own, as a planned session's sends do.
pub(super) fn untooled(text: &str) -> SubmissionRequest {
    let mut request = request(text);
    request.tools = None;
    request.policy_allowed = Default::default();
    request
}

/// The session's first send freezes the plan its send fetched: the run is sent the manifest's
/// tools and opens with its system text, its start records the manifest, and a later plain send
/// runs under the same manifest with no system text of its own.
#[tokio::test]
async fn a_planned_session_runs_on_the_manifests_tools_and_system_text() {
    let executor = Arc::new(executor(
        vec![text_step("a1", "hello"), text_step("a2", "again")],
        None,
    ));
    let parts = SharedParts::new(Box::new(MemoryParts::default()));
    let backend: &'static MemoryBackend = Box::leak(Box::default());
    let session = Session::create(
        backend,
        SessionAddr(ADDR.into()),
        triple(),
        &deployment(),
        false,
    )
    .await
    .unwrap();
    let actor = StoreActor::new(bind(), session, executor.clone(), Box::new(parts.clone()));
    let (commands, receiver) = mpsc::unbounded_channel();
    let commands = Commands::over(commands, backend);
    let served = tokio::spawn(actor.serve(receiver));
    let manifest = plan_manifest("plan-1", serde_json::json!({}));
    assert!(matches!(
        send_planned(
            &commands,
            "r1",
            untooled("first"),
            "plan-1",
            Some(manifest.clone())
        )
        .await,
        SendOutcome::Active { .. }
    ));
    idle(&commands).await;
    // A later send naming tools of its own, which the plan's tools leave no room for.
    assert!(matches!(
        send_exactly(
            &commands,
            "r2",
            request("second"),
            SendKey::Minted,
            broca_protocol::Delivery::Queue,
            None
        )
        .await,
        SendOutcome::DeliveryRefused { field: "tools", .. }
    ));
    assert!(matches!(
        send_with(&commands, "r2", untooled("second"), SendKey::Minted).await,
        SendOutcome::Active { .. }
    ));
    idle(&commands).await;
    drop(commands);
    let session = served.await.unwrap();
    let calls = executor.provider.inner.calls();
    assert_eq!(calls.len(), 2);
    for call in &calls {
        let names: Vec<_> = call.tools.iter().map(|tool| tool.name.as_str()).collect();
        assert_eq!(names, ["read", "edit"]);
    }
    assert_eq!(
        calls[0].prompt[0].role,
        broca_protocol::content::Role::System
    );
    assert_eq!(
        calls[0].prompt[0].content,
        [ContentBlock::Text {
            text: "you are a worker".into()
        }]
    );
    let systems = |call: &broca_protocol::request::CallOptions| {
        call.prompt
            .iter()
            .filter(|message| message.role == broca_protocol::content::Role::System)
            .count()
    };
    assert_eq!(systems(&calls[1]), 1, "the later run adds no system text");
    for start in [
        session.operations().owner.first_start.as_ref().unwrap(),
        session
            .operations()
            .run
            .as_ref()
            .unwrap()
            .start
            .as_ref()
            .unwrap(),
    ] {
        let admission = broca_session_loop::run::admission_of_start(start, &parts).unwrap();
        assert_eq!(
            admission.manifest.as_deref(),
            Some(&manifest),
            "{}",
            start.run_id
        );
    }
}

/// Sends `request` exactly as given as `run_id`, ordered to start its run on an idle session,
/// carrying the plan `manifest` when given. Returns the channel its answer comes on.
pub(super) fn send_idle_start(
    commands: &mpsc::UnboundedSender<LineageCmd>,
    run_id: &str,
    request: SubmissionRequest,
    manifest: Option<broca_records::record::PlanManifest>,
) -> oneshot::Receiver<SendOutcome> {
    send_ordered(commands, run_id, request, &["idle_start"], manifest)
}

fn send_ordered(
    commands: &mpsc::UnboundedSender<LineageCmd>,
    run_id: &str,
    request: SubmissionRequest,
    modes: &[&str],
    manifest: Option<broca_records::record::PlanManifest>,
) -> oneshot::Receiver<SendOutcome> {
    let (reply, answer) = oneshot::channel();
    commands
        .send(LineageCmd::Send {
            send: crate::session_cmd::ActorSend {
                opening_agent_id: None,
                list_wait: Default::default(),
                session_class: None,
                retention: None,
                stop_sequences_named: false,
                conversation_key: None,
                title: None,
                run_id: Some(RunId(run_id.into())),
                request: Box::new(request),
                kind: RunKind::FreshOrResume,
                key: SendKey::Minted,
                skip_materialization: false,
                delivery: broca_protocol::Delivery::Queue,
                plan: manifest.map(|manifest| {
                    Box::new(crate::actor::SendPlan {
                        identity: manifest.plan_identity.clone(),
                        manifest: Some(Arc::new(manifest)),
                        model_check: None,
                    })
                }),
                order: Some(Box::new(
                    serde_json::from_value(serde_json::json!({"modes": modes})).unwrap(),
                )),
            },
            reply,
        })
        .unwrap();
    answer
}

/// The session's creating send, ordered to start its run at once, freezes the plan it carries
/// as a plain creating send does: the run is sent the manifest's tools and opens with its system
/// text, and its start records the manifest. So does the run a reopened session starts for it
/// when the process stopped between the send's record and its run's start.
#[tokio::test]
async fn an_ordered_creating_send_runs_on_its_plan() {
    for crash in [false, true] {
        let reached = Arc::new(Notify::new());
        let mut first = executor(vec![text_step("a1", "hello")], None);
        if crash {
            first.drain_gate = Some((Arc::clone(&reached), Arc::new(Notify::new())));
        }
        let mut provider = first.provider.inner.clone();
        let parts = SharedParts::new(Box::new(MemoryParts::default()));
        let (commands, served, backend) = actor_with(first, parts.clone()).await;
        let manifest = plan_manifest("plan-1", serde_json::json!({}));
        let answer = send_idle_start(&commands, "r1", untooled("first"), Some(manifest.clone()));
        let served = if crash {
            reached.notified().await;
            served.abort();
            let _ = served.await;
            let again = executor(vec![text_step("a1", "hello")], None);
            provider = again.provider.inner.clone();
            let (commands, served) = reopen(backend, Arc::new(again), &parts).await;
            idle(&commands).await;
            served
        } else {
            let outcome = answer.await.unwrap();
            assert!(matches!(outcome, SendOutcome::Active { .. }), "{outcome:?}");
            idle(&commands).await;
            drop(commands);
            served
        };
        let session = served.await.unwrap();
        let calls = provider.calls();
        assert_eq!(calls.len(), 1, "crash: {crash}");
        let names: Vec<_> = calls[0]
            .tools
            .iter()
            .map(|tool| tool.name.as_str())
            .collect();
        assert_eq!(names, ["read", "edit"], "crash: {crash}");
        assert_eq!(
            calls[0].prompt[0].content,
            [ContentBlock::Text {
                text: "you are a worker".into()
            }],
            "crash: {crash}"
        );
        let start = session.operations().owner.first_start.as_ref().unwrap();
        let admission = broca_session_loop::run::admission_of_start(start, &parts).unwrap();
        assert_eq!(
            admission.manifest.as_deref(),
            Some(&manifest),
            "crash: {crash}"
        );
    }
}

/// An owner's send reopening the session's scope at a later epoch, ordered to start its run at
/// once, runs under that epoch, though the process stopped between the send's record and its
/// run's start: the reopened session's run records the epoch the send was admitted under, not
/// the one it replaced.
#[tokio::test]
async fn an_ordered_reopen_keeps_its_epoch_across_a_stop_before_its_run() {
    let core = broca_protocol::BindPrincipal::Reserved {
        module_id: "prefrontal-core".into(),
    };
    let scoped = |text: &str, epoch: u64| {
        let mut request = untooled(text);
        request.principal = Some(core.clone());
        request.scope = broca_protocol::SendScope::Stamped(broca_protocol::BindScope {
            scope: broca_protocol::SessionScope {
                owner: core.clone(),
                agent_id_frozen: false,
                scope_ref: "head-1".into(),
                scope_epoch: epoch,
                flow_id: None,
                sender: None,
                agent_id: None,
                run_id: None,
            },
            owner_authorized: true,
            kind: broca_protocol::ScopeKind::Head,
            parent: None,
            parent_state: None,
        });
        request
    };
    let reached = Arc::new(Notify::new());
    let mut first = executor(vec![text_step("a1", "hello")], None);
    first.drain_gate = Some((Arc::clone(&reached), Arc::new(Notify::new())));
    let parts = SharedParts::new(Box::new(MemoryParts::default()));
    let (commands, served, backend) = actor_with(first, parts.clone()).await;
    let outcome = send_exactly(
        &commands,
        "r1",
        scoped("first", 1),
        SendKey::Minted,
        broca_protocol::Delivery::Queue,
        None,
    )
    .await;
    assert!(matches!(outcome, SendOutcome::Active { .. }), "{outcome:?}");
    idle(&commands).await;
    let _answer = send_idle_start(&commands, "r2", scoped("reopening", 2), None);
    reached.notified().await;
    served.abort();
    let _ = served.await;
    let again = Arc::new(executor(vec![text_step("a2", "again")], None));
    let (commands, served) = reopen(backend, again, &parts).await;
    idle(&commands).await;
    drop(commands);
    let session = served.await.unwrap();
    let run = session.operations().run.as_ref().unwrap();
    assert_eq!(run.run_id, "r2");
    let scope = serde_json::to_value(&run.start.as_ref().unwrap().scope).unwrap();
    assert_eq!(scope["scope_epoch"], 2, "{scope}");
}

/// A session whose history froze its owner's scope at epoch 1, reopened from its stored files
/// as a session moved in from another computer is, then sent to by its owner over a route
/// stamped with the same owner and ref at epoch 2 (the owner re-synced the scope there): the
/// run records epoch 2, the epoch the send was stamped with.
#[tokio::test]
async fn a_reopened_session_records_the_later_epoch_its_owner_sends_under() {
    let core = broca_protocol::BindPrincipal::Reserved {
        module_id: "prefrontal".into(),
    };
    let scoped = |text: &str, epoch: u64| {
        let mut request = untooled(text);
        request.principal = Some(core.clone());
        request.scope = broca_protocol::SendScope::Stamped(broca_protocol::BindScope {
            scope: broca_protocol::SessionScope {
                owner: core.clone(),
                agent_id_frozen: false,
                scope_ref: "head-1".into(),
                scope_epoch: epoch,
                flow_id: None,
                sender: None,
                agent_id: None,
                run_id: None,
            },
            owner_authorized: true,
            kind: broca_protocol::ScopeKind::Head,
            parent: None,
            parent_state: None,
        });
        request
    };
    let parts = SharedParts::new(Box::new(MemoryParts::default()));
    let (commands, served, backend) = actor_with(
        executor(vec![text_step("a1", "hello")], None),
        parts.clone(),
    )
    .await;
    let outcome = send_exactly(
        &commands,
        "r1",
        scoped("first", 1),
        SendKey::Minted,
        broca_protocol::Delivery::Queue,
        None,
    )
    .await;
    assert!(matches!(outcome, SendOutcome::Active { .. }), "{outcome:?}");
    idle(&commands).await;
    drop(commands);
    let _ = served.await;

    let again = Arc::new(executor(vec![text_step("a2", "again")], None));
    let (commands, served) = reopen(backend, again, &parts).await;
    let outcome = send_exactly(
        &commands,
        "r2",
        scoped("after the move", 2),
        SendKey::Minted,
        broca_protocol::Delivery::Queue,
        None,
    )
    .await;
    assert!(matches!(outcome, SendOutcome::Active { .. }), "{outcome:?}");
    idle(&commands).await;
    drop(commands);
    let session = served.await.unwrap();
    let run = session.operations().run.as_ref().unwrap();
    assert_eq!(run.run_id, "r2");
    let scope = serde_json::to_value(&run.start.as_ref().unwrap().scope).unwrap();
    assert_eq!(scope["scope_epoch"], 2, "{scope}");
}

/// A later send's plan must be the one the session froze: the same plan runs as an ordinary
/// send, another is refused naming both, and nothing is written for the refusal.
#[tokio::test]
async fn a_later_send_with_another_plan_is_refused() {
    let (commands, served, _) = actor(executor(
        vec![text_step("a1", "hello"), text_step("a2", "again")],
        None,
    ))
    .await;
    let manifest = plan_manifest("plan-1", serde_json::json!({}));
    assert!(matches!(
        send_planned(&commands, "r1", untooled("first"), "plan-1", Some(manifest)).await,
        SendOutcome::Active { .. }
    ));
    idle(&commands).await;
    assert!(matches!(
        send_planned(&commands, "r2", untooled("second"), "plan-2", None).await,
        SendOutcome::PlanRefused(broca_fetch_plan::Refusal::PlanDrift { .. })
    ));
    assert!(matches!(
        send_planned(&commands, "r3", untooled("third"), "plan-1", None).await,
        SendOutcome::Active { .. }
    ));
    idle(&commands).await;
    drop(commands);
    let session = served.await.unwrap();
    assert_eq!(starts(&session).await, 2, "the refused send started no run");
    // The first run opens with the manifest's system text, as its input recorded it.
    assert_eq!(
        texts(&session).await,
        ["you are a worker", "first", "hello", "third", "again"]
    );
}

/// A plan that confines its tools can't start a session that has no scope: the refusal names
/// the preset, and nothing is written.
#[tokio::test]
async fn a_confining_plan_without_a_scope_is_refused() {
    let (commands, served, _) = actor(executor(vec![text_step("a1", "hello")], None)).await;
    let manifest = plan_manifest(
        "plan-1",
        serde_json::json!({"tool_items": [{"preset": "worker"}]}),
    );
    assert!(matches!(
        send_planned(&commands, "r1", untooled("first"), "plan-1", Some(manifest)).await,
        SendOutcome::ScopeRefused(broca_core::ScopeRefusal::ScopeRequired { preset: "worker" })
    ));
    drop(commands);
    let session = served.await.unwrap();
    assert_eq!(starts(&session).await, 0);
}

/// A send leaving its model to the session runs on the model the session's plan selected.
#[tokio::test]
async fn a_send_leaving_its_model_runs_on_the_plans_model() {
    let (commands, served, _) = actor(executor(
        vec![text_step("a1", "hello"), text_step("a2", "again")],
        None,
    ))
    .await;
    let manifest = plan_manifest(
        "plan-1",
        serde_json::json!({"model": {"provider": "stub", "model": "planned"}}),
    );
    assert!(matches!(
        send_planned(&commands, "r1", untooled("first"), "plan-1", Some(manifest)).await,
        SendOutcome::Active { .. }
    ));
    idle(&commands).await;
    let mut inheriting = untooled("second");
    inheriting
        .inherit_frozen
        .insert(broca_protocol::request::InheritedParam::Model);
    assert!(matches!(
        send_with(&commands, "r2", inheriting, SendKey::Minted).await,
        SendOutcome::Active { .. }
    ));
    idle(&commands).await;
    drop(commands);
    let session = served.await.unwrap();
    let start = session
        .operations()
        .run
        .as_ref()
        .unwrap()
        .start
        .as_ref()
        .unwrap();
    assert_eq!(start.run_id, "r2");
    assert_eq!(start.model.model_id, "planned");
}

/// A steer that leaves its model to the session and finds no running run to join (the run it
/// meant to join has ended) starts a run on that run's model and variant, never on the empty
/// placeholder the serve layer leaves in the send.
#[tokio::test]
async fn a_steer_finding_no_run_starts_one_on_the_latest_runs_model() {
    let parts = SharedParts::new(Box::new(MemoryParts::default()));
    let (commands, served, _) = actor_with(
        executor(
            vec![text_step("a1", "hello"), text_step("a2", "again")],
            None,
        ),
        parts.clone(),
    )
    .await;
    let mut first = untooled("first");
    first.model = broca_protocol::ModelHandle::new("stub", "chosen");
    first.variant = Some("high".into());
    assert!(matches!(
        send_with(&commands, "r1", first, SendKey::Minted).await,
        SendOutcome::Active { .. }
    ));
    idle(&commands).await;
    let mut steer = untooled("late steer");
    steer.model = broca_protocol::ModelHandle::new("", "");
    steer
        .inherit_frozen
        .insert(broca_protocol::request::InheritedParam::Model);
    assert!(matches!(
        send_as(
            &commands,
            "r2",
            steer,
            SendKey::Minted,
            broca_protocol::Delivery::Steer
        )
        .await,
        SendOutcome::Active { .. }
    ));
    idle(&commands).await;
    drop(commands);
    let session = served.await.unwrap();
    let start = session
        .operations()
        .run
        .as_ref()
        .unwrap()
        .start
        .as_ref()
        .unwrap();
    assert_eq!(start.run_id, "r2");
    let admission = broca_session_loop::run::admission_of_start(start, &parts).unwrap();
    assert_eq!(
        admission.model,
        broca_protocol::ModelHandle::new("stub", "chosen")
    );
    assert_eq!(admission.variant.as_deref(), Some("high"));
}

/// A send queued behind a planned session's running run drains under the session's plan: its
/// run is sent the manifest's tools and records the manifest on its start.
#[tokio::test]
async fn a_queued_send_drains_under_the_sessions_plan() {
    let gate = Arc::new(Notify::new());
    let executor = Arc::new(executor(
        vec![text_step("a1", "hello"), text_step("a2", "again")],
        Some(Arc::clone(&gate)),
    ));
    let parts = SharedParts::new(Box::new(MemoryParts::default()));
    let backend: &'static MemoryBackend = Box::leak(Box::default());
    let session = Session::create(
        backend,
        SessionAddr(ADDR.into()),
        triple(),
        &deployment(),
        false,
    )
    .await
    .unwrap();
    let actor = StoreActor::new(bind(), session, executor.clone(), Box::new(parts.clone()));
    let (commands, receiver) = mpsc::unbounded_channel();
    let commands = Commands::over(commands, backend);
    let served = tokio::spawn(actor.serve(receiver));
    let manifest = plan_manifest("plan-1", serde_json::json!({}));
    assert!(matches!(
        send_planned(
            &commands,
            "r1",
            untooled("first"),
            "plan-1",
            Some(manifest.clone())
        )
        .await,
        SendOutcome::Active { .. }
    ));
    assert!(matches!(
        send_with(&commands, "r2", untooled("second"), SendKey::Minted).await,
        SendOutcome::Pending { .. }
    ));
    gate.notify_one();
    gate.notify_one();
    idle(&commands).await;
    drop(commands);
    let session = served.await.unwrap();
    let calls = executor.provider.inner.calls();
    assert_eq!(calls.len(), 2);
    let names: Vec<_> = calls[1]
        .tools
        .iter()
        .map(|tool| tool.name.as_str())
        .collect();
    assert_eq!(names, ["read", "edit"]);
    let start = session
        .operations()
        .run
        .as_ref()
        .unwrap()
        .start
        .as_ref()
        .unwrap();
    assert_eq!(start.run_id, "r2");
    let admission = broca_session_loop::run::admission_of_start(start, &parts).unwrap();
    assert_eq!(admission.manifest.as_deref(), Some(&manifest));
}

/// The deployment's setup parts store over `backend`, as a store session's actor uses it.
fn setup_storage(
    backend: &'static MemoryBackend,
) -> broca_session_loop::durable::SetupParts<&'static MemoryBackend> {
    broca_session_loop::durable::SetupParts {
        backend,
        key: deployment().setup_key(),
    }
}

/// The parts the deployment's setup store holds on `backend`, as a process loads them at start.
async fn loaded_parts(backend: &'static MemoryBackend) -> SharedParts {
    let key = deployment().setup_key();
    let loaded = broca_session_store::setup::SetupStore::new(&backend, &key)
        .load_all()
        .await
        .unwrap();
    SharedParts::new(Box::new(
        broca_session_loop::parts::DeploymentParts::loaded(loaded),
    ))
}

/// With durable setup storage, every part a run's start names is in the deployment's setup
/// store by the time the start is, and a process started afresh, holding only what the store
/// loads, reads the session's runs back: a planned session's next send runs on its frozen
/// manifest, and a queued send that drained under it too.
#[tokio::test]
async fn setup_parts_are_stored_before_the_records_naming_them() {
    let gate = Arc::new(Notify::new());
    let executor = Arc::new(executor(
        vec![
            text_step("a1", "hello"),
            text_step("a2", "again"),
            text_step("a3", "third"),
        ],
        Some(Arc::clone(&gate)),
    ));
    let backend: &'static MemoryBackend = Box::leak(Box::default());
    let session = Session::create(
        backend,
        SessionAddr(ADDR.into()),
        triple(),
        &deployment(),
        false,
    )
    .await
    .unwrap();
    let parts = SharedParts::new(Box::new(
        broca_session_loop::parts::DeploymentParts::default(),
    ));
    let actor = StoreActor::new(bind(), session, executor.clone(), Box::new(parts))
        .with_storage(setup_storage(backend));
    let (commands, receiver) = mpsc::unbounded_channel();
    let commands = Commands::over(commands, backend);
    let served = tokio::spawn(actor.serve(receiver));
    let manifest = plan_manifest("plan-1", serde_json::json!({}));
    assert!(matches!(
        send_planned(
            &commands,
            "r1",
            untooled("first"),
            "plan-1",
            Some(manifest.clone())
        )
        .await,
        SendOutcome::Active { .. }
    ));
    // The run's start is durable now, and nothing else has been appended: every part it names
    // must already be in the setup store.
    let stored_with_start: std::collections::BTreeSet<_> =
        broca_session_store::setup::SetupStore::new(&backend, &deployment().setup_key())
            .load_all()
            .await
            .unwrap()
            .into_iter()
            .map(|(digest, _)| digest.0)
            .collect();
    assert!(matches!(
        send_with(&commands, "r2", untooled("second"), SendKey::Minted).await,
        SendOutcome::Pending { .. }
    ));
    gate.notify_one();
    gate.notify_one();
    idle(&commands).await;
    drop(commands);
    let session = served.await.unwrap();
    drop(session);

    // A fresh process: only what the setup store holds.
    let parts = loaded_parts(backend).await;
    let session = Session::load(backend, SessionAddr(ADDR.into()), &triple(), &deployment())
        .await
        .unwrap();
    let first = session.operations().owner.first_start.as_ref().unwrap();
    assert!(!first.setup.is_empty());
    for part in &first.setup {
        assert!(
            stored_with_start.contains(&part.digest.0),
            "{part:?} was not stored before the run start naming it"
        );
    }
    for start in [
        first,
        session
            .operations()
            .run
            .as_ref()
            .unwrap()
            .start
            .as_ref()
            .unwrap(),
    ] {
        let admission = broca_session_loop::run::admission_of_start(start, &parts).unwrap();
        assert_eq!(
            admission.manifest.as_deref(),
            Some(&manifest),
            "{}",
            start.run_id
        );
    }
    let actor = StoreActor::new(bind(), session, executor.clone(), Box::new(parts))
        .with_storage(setup_storage(backend));
    let (commands, receiver) = mpsc::unbounded_channel();
    let commands = Commands::over(commands, backend);
    let served = tokio::spawn(actor.serve(receiver));
    gate.notify_one();
    assert!(matches!(
        send_with(&commands, "r3", untooled("third"), SendKey::Minted).await,
        SendOutcome::Active { .. }
    ));
    idle(&commands).await;
    drop(commands);
    let session = served.await.unwrap();
    let start = session
        .operations()
        .run
        .as_ref()
        .unwrap()
        .start
        .as_ref()
        .unwrap();
    assert_eq!(start.run_id, "r3");
    let calls = executor.provider.inner.calls();
    let names: Vec<_> = calls[2]
        .tools
        .iter()
        .map(|tool| tool.name.as_str())
        .collect();
    assert_eq!(names, ["read", "edit"]);
}

/// A run still running when the actor stops, as at a module stop, is stopped mid model step and
/// sealed: no call of its step was dispatched, so the seal pauses it for the restart, which
/// sends the step again. No further model call is made now, it is never `Cancelled`, which
/// records a caller's decision nobody made, and nothing queued starts after it.
#[tokio::test]
async fn a_run_running_at_a_stop_pauses_for_the_restart_by_the_shutdown_seal() {
    let gate = Arc::new(Notify::new());
    let executor = executor(
        vec![
            text_step("a1", "never finished"),
            text_step("a2", "never sent"),
        ],
        Some(Arc::clone(&gate)),
    );
    let (commands, served, _) = actor(executor).await;
    assert!(matches!(
        send(&commands, "r1", "first").await,
        SendOutcome::Active { .. }
    ));
    assert!(matches!(
        send(&commands, "r2", "second").await,
        SendOutcome::Pending { .. }
    ));
    // The run waits on its first model call; the actor stops with it running. A stop that
    // waits on the run instead of ending it would never return, so it fails here by name.
    drop(commands);
    let session = tokio::time::timeout(std::time::Duration::from_secs(10), served)
        .await
        .expect("the actor stops without waiting on its running run")
        .unwrap();
    let run = session.operations().run.as_ref().unwrap();
    assert_eq!(run.run_id, "r1", "the queued send never started");
    assert_eq!(run.finished, None);
    assert_eq!(run.paused, Some(broca_protocol::PauseReason::Restart));
    let ends: Vec<_> = session
        .open_log_records()
        .await
        .unwrap()
        .into_iter()
        .filter_map(|(_, record)| match record {
            Record::RunEnd(end) => Some(end),
            _ => None,
        })
        .collect();
    assert!(ends.is_empty(), "{ends:?}");
    assert_eq!(session.operations().queue.len(), 1, "r2 stays queued");
}

/// A module's session address inventory, as a daemon's: the store a scoped `route.bind` records
/// its reservation in.
pub(super) struct Inventory {
    pub(super) store: Arc<broca_store::SqliteStore>,
    db: std::path::PathBuf,
}

impl Inventory {
    /// A complete inventory in `dir`, beside the state root `state_root` it reads WALs from.
    pub(super) fn open(dir: &std::path::Path, state_root: &std::path::Path) -> Self {
        let db = dir.join("store.db");
        let store = Arc::new(broca_store::SqliteStore::open(&db).unwrap());
        broca_store::session_refs::migrate(
            &db,
            &broca_store::session_refs::StoredSessions::new(state_root),
        )
        .unwrap();
        Self { store, db }
    }

    /// Records `session`'s address as a bind naming it does, from a route stamped with the scope
    /// `reservation` names when one is given, which reserves the session for that scope.
    pub(super) fn reserve(
        &self,
        session: &BindIdentity,
        reservation: Option<&broca_store::session_address::ScopeReservation>,
    ) {
        let reserved = self
            .store
            .resolve_session_address(session, Some(&session.project_root), reservation)
            .unwrap();
        assert_eq!(&reserved, session);
    }

    /// Damages `session`'s reservation row so its owner no longer decodes.
    pub(super) fn damage(&self, session: &BindIdentity) {
        let changed = rusqlite::Connection::open(&self.db)
            .unwrap()
            .execute(
                "UPDATE session_scope_reservation SET owner = 'not a principal' WHERE address = ?1",
                [broca_core::session_addr(session)],
            )
            .unwrap();
        assert_eq!(changed, 1, "the session's address was reserved");
    }
}

/// Opens actors that answer only `ResumeHeld`: the first closes as the command arrives, answering
/// it as a closing actor does, and every later one resumes.
struct ClosesOnceOpener {
    opens: std::sync::atomic::AtomicU64,
}

#[async_trait]
impl crate::registry::LineageOpener for ClosesOnceOpener {
    /// A session store whose runtime never opens: this opener keeps no sessions.
    fn store_slot(&self) -> &Arc<crate::store_open::StoreSlot> {
        static SLOT: std::sync::OnceLock<Arc<crate::store_open::StoreSlot>> =
            std::sync::OnceLock::new();
        SLOT.get_or_init(|| {
            Arc::new(crate::store_open::StoreSlot::awaiting_key(
                std::path::Path::new("/nonexistent-broca-test-store"),
                1,
            ))
        })
    }

    async fn open(
        &self,
        key: &BindIdentity,
        gen: u64,
        registry: crate::registry::RegistryHandle,
    ) -> Result<crate::registry::ActorHandle, crate::registry::OpenError> {
        let first = self.opens.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 0;
        let (tx, mut commands) = mpsc::channel(8);
        let key = key.clone();
        tokio::spawn(async move {
            while let Some(command) = commands.recv().await {
                if first {
                    let close = registry.begin_close(&key, gen);
                    super::reopen(command);
                    drop(close);
                    return;
                }
                if let LineageCmd::ResumeHeld { reply } = command {
                    let _ = reply.send(Ok(()));
                }
            }
        });
        Ok(crate::registry::ActorHandle {
            tx,
            gen,
            session_id: None,
            run_in_flight: Arc::default(),
            first_episode: Arc::default(),
        })
    }
}

/// A late result that reaches an actor as it closes is handed to the session's next actor, as
/// every other command is, instead of failing back to the puller until its next pull.
#[tokio::test]
async fn a_held_resume_meeting_a_closing_actor_reaches_the_next_one() {
    let opener = Arc::new(ClosesOnceOpener {
        opens: std::sync::atomic::AtomicU64::new(0),
    });
    let registry = crate::LineageRegistry::new(opener.clone());
    let result = tokio::time::timeout(
        broca_test_support::EVENT_HANG_GUARD,
        registry.resume_held_run(&bind()),
    )
    .await
    .expect("the resume is answered");
    assert_eq!(result, Ok(()));
    assert_eq!(
        opener.opens.load(std::sync::atomic::Ordering::SeqCst),
        2,
        "the session was opened again for the resume"
    );
}

mod decoded_parts;
mod named_send;

/// A fresh run refused before it exists, here because the session's recovery registration can't
/// be written, lets go of the attachment bytes its send staged, as a send its transforms refuse
/// does: no run is left to store them.
#[tokio::test]
async fn a_run_refused_before_it_exists_lets_its_staged_media_go() {
    let backend: &'static MemoryBackend = Box::leak(Box::default());
    let session = Session::create(
        backend,
        SessionAddr(ADDR.into()),
        triple(),
        &deployment(),
        false,
    )
    .await
    .unwrap();
    // The registration is a file in a folder that isn't there, so writing it fails.
    let missing = broca_test_support::scratch_root().join(format!(
        "store-actor-no-recovery-index-{}",
        std::process::id()
    ));
    let mut actor = StoreActor::new(
        bind(),
        session,
        Arc::new(executor(Vec::new(), None)),
        Box::new(SharedParts::new(Box::new(MemoryParts::default()))),
    )
    .with_recovery_index(missing);
    let reference = broca_protocol::MediaRef {
        kind: broca_protocol::content::MediaKind::Image,
        mime: "image/png".into(),
        byte_size: 3,
        sha256: "0".repeat(64),
        width: Some(1),
        height: Some(1),
    };
    actor.held.hold(&reference, Arc::new(vec![1, 2, 3]));
    let start = super::Start {
        conversation_key: None,
        run_id: RunId("r1".into()),
        one_shot: false,
        request: request("look"),
        title: None,
        send_id: None,
        identity: None,
        sent_by: None,
        scope: None,
        manifest: None,
        session_class: None,
        prepared: super::Prepared::default(),
        message_marks: None,
    };
    let (reply, answer) = oneshot::channel();
    actor
        .start_run_under(
            start,
            None,
            Some(reply),
            StoreRunMode::Fresh,
            tokio_util::sync::CancellationToken::new(),
        )
        .await;
    let refused = answer.await.unwrap();
    assert!(matches!(refused, SendOutcome::Transient(_)), "{refused:?}");
    assert!(actor.run.is_none(), "no run started");
    assert!(actor.held.is_empty(), "the staged media is still held");
}

#[test]
fn warn_refusal_logs_fixed_sentence_with_operation_field() {
    let session = BindIdentity::new("/p", "harness", "s1");
    let capture = broca_test_support::LogCapture::new();
    capture.in_scope(|| {
        super::warn_refusal(&session, Some("run-1"), "admit a queued send", "disk full");
    });
    let events = capture.events();
    assert_eq!(events.len(), 1, "{events:?}");
    assert_eq!(events[0].target, "broca.store_actor");
    assert_eq!(events[0].level, tracing::Level::WARN);
    assert_eq!(events[0].message(), "store actor operation failed");
    assert_eq!(
        events[0].fields.get("operation").map(String::as_str),
        Some("admit a queued send")
    );
    assert!(events[0]
        .fields
        .get("error")
        .is_some_and(|e| e.contains("disk full")));
}

//! A chat whose cuts were sealed is compared with one of the same messages in which nothing was
//! ever sealed, under the same views: every request must be the same, byte for byte, but for what
//! a seal removed from finished replies.

use std::sync::Mutex;

use async_trait::async_trait;
use broca_core::compaction_v2 as v2;
use broca_core::compaction_v2::protocol::view::{Edit, InsertedMessage};
use broca_core::compaction_v2::received::ReceivedView;
use broca_core::provider::StubProvider;
use broca_core::stub_plane::StubToolPlane;
use broca_protocol::content::{
    AssistantMessage, EncryptedReasoningFormat, FinishReason, TextProviderFormat,
    TextProviderState, ToolCall,
};
use broca_protocol::{
    AttemptOutcome, BindIdentity, CallOptions, MessageId, ModelAttempt, NormalizedEvent,
    ProviderControl, RunId, SubmissionRequest, ToolCallId, Usage,
};
use broca_provider::wire::FrozenRenderConfig;
use broca_session_store::backend::{MemoryBackend, SessionAddr};
use broca_session_store::head::SessionTriple;
use broca_session_store::keys::DeploymentKey;
use broca_session_store::record::{Notice, Record, ResultAppend, RideEnvelope, RideForm};
use broca_session_store::session::{Session, SessionError};
use serde_json::{json, Value};

use super::*;
use crate::parts::MemoryParts;
use crate::recorded_request::Through;
use crate::run::{waiting_cut::NEVER_SEALS, Seams};

mod edges;
mod fallback;
mod families;
mod generated;
mod repaired;
mod restarts;
mod rides;

fn bind() -> BindIdentity {
    BindIdentity::new("/project", "window", "s1")
}

/// A compaction provider that answers each ride with the next of `rides`, and keeps the notices
/// it was sent.
#[derive(Default)]
struct Scripted {
    rides: Mutex<Vec<View>>,
    notices: Mutex<Vec<Value>>,
}

#[async_trait]
impl broca_core::CompactionPlane for Scripted {
    async fn setup(
        &self,
        _: &str,
        _: &BindIdentity,
        _: Option<&broca_protocol::SessionScope>,
        _: broca_core::compaction_provider::setup::SetupRequest,
    ) -> Result<
        broca_core::compaction_provider::setup::SetupAnswer,
        broca_core::CompactionUnavailable,
    > {
        panic!("a session on the current compaction contract never calls the first protocol")
    }

    async fn provider_capabilities(&self, _: &str) -> broca_core::ProviderCapabilities {
        broca_core::ProviderCapabilities::Declared(vec!["compaction-signed-floor/v1".into()])
    }

    async fn call_v2(
        &self,
        _: &str,
        _: &BindIdentity,
        _: Option<&broca_protocol::SessionScope>,
        method: &str,
        params: Value,
        _: u64,
    ) -> Result<Box<serde_json::value::RawValue>, v2::runtime::CallError> {
        let answer = match method {
            "compaction.setup" => json!({"answer": "ready"}),
            "compaction.notice" => {
                self.notices.lock().unwrap().push(params);
                json!({"answer": "received"})
            }
            "compaction.ride" => {
                let mut rides = self.rides.lock().unwrap();
                if rides.is_empty() {
                    json!({"answer": "nothing"})
                } else {
                    json!({"answer": "view", "view": rides.remove(0)})
                }
            }
            other => panic!("unexpected compaction method {other}"),
        };
        Ok(serde_json::value::to_raw_value(&answer).unwrap())
    }
}

/// What an edit of a compared view does, by message ordinals, which both chats share.
#[derive(Clone, Debug, PartialEq)]
enum Does {
    Cut(u64),
    Drop(u64),
    DropPart(u64, String),
    /// The output of the message's first call.
    Trim(u64),
    InsertBefore(u64),
}

/// One of the two compared chats.
struct Chat {
    backend: &'static MemoryBackend,
    session: Session<&'static MemoryBackend>,
    parts: MemoryParts,
    /// The compaction state the open session keeps for all its runs.
    views: Arc<v2::session::Session>,
    seals: bool,
    /// The frozen render config of its runs.
    config: Value,
    /// Whether its runs offer the tool `read`. Without it a call of the tool gets an error, as one
    /// the run doesn't have, which most of these tests don't mind.
    offers_read: bool,
    plane: Scripted,
}

fn addr() -> SessionAddr {
    SessionAddr("0123456789abcdef".into())
}

fn triple() -> SessionTriple {
    SessionTriple {
        project_root: "/project".into(),
        harness: "window".into(),
        session: "s1".into(),
    }
}

fn key() -> DeploymentKey {
    DeploymentKey::new(1, &[7; 32])
}

/// `config` as a run freezes it now, counting repeated calls after its input.
fn frozen(config: &FrozenRenderConfig) -> Value {
    let mut config = serde_json::to_value(config).unwrap();
    config["repetition_after_input"] = true.into();
    crate::repetition::freeze_warning_rules(config)
}

impl Chat {
    async fn new(seals: bool, config: &Value, joins: bool) -> Self {
        let backend: &'static MemoryBackend = Box::leak(Box::default());
        let session = Session::create(backend, addr(), triple(), &key(), joins)
            .await
            .unwrap();
        Self {
            backend,
            session,
            parts: MemoryParts::default(),
            views: Arc::default(),
            seals,
            config: config.clone(),
            offers_read: false,
            plane: Scripted::default(),
        }
    }

    /// Two chats that differ only in whether an applied cut is sealed.
    async fn pair(config: &Value) -> [Self; 2] {
        [
            Self::new(true, config, false).await,
            Self::new(false, config, false).await,
        ]
    }

    /// The chat as a new process opens it from what `backend` holds.
    async fn opened(&self, backend: &'static MemoryBackend) -> Self {
        let session = Session::load(backend, addr(), &triple(), &key())
            .await
            .unwrap();
        let views: Arc<v2::session::Session> = Arc::default();
        let restored = crate::compaction::restore_live(&session, &bind()).await;
        views.restore(restored.unwrap()).await;
        Self {
            backend,
            session,
            parts: MemoryParts {
                parts: self.parts.parts.clone(),
            },
            views,
            seals: self.seals,
            config: self.config.clone(),
            offers_read: self.offers_read,
            plane: Scripted::default(),
        }
    }

    fn window_start(&self) -> u64 {
        self.session.conversation.window_start()
    }

    /// The chat's entries; none before it is on the compaction contract.
    async fn entries(&self) -> Vec<Entry> {
        if !self.session.operations.on_contract() {
            return Vec::new();
        }
        let stored = self
            .session
            .compaction_entries(1, usize::MAX)
            .await
            .unwrap();
        stored
            .iter()
            .map(|stored| crate::entries::project(stored).unwrap())
            .collect()
    }

    /// The view `version` of `does`, an edit `earlier` holds keeping its version.
    async fn view(&self, version: u64, does: &[Does], earlier: &[(Does, u64)]) -> View {
        self.view_over(&self.entries().await, version, does, earlier)
    }

    /// [`Self::view`] of a chat whose entries are `entries`.
    fn view_over(
        &self,
        entries: &[Entry],
        version: u64,
        does: &[Does],
        earlier: &[(Does, u64)],
    ) -> View {
        let at = |ordinal: u64| {
            entries
                .iter()
                .find(|entry| entry.ordinal == ordinal)
                .unwrap()
        };
        let edits = does.iter().map(|does| {
            let op = match does {
                Does::Cut(ordinal) => EditOp::Cut {
                    through: at(*ordinal).mid.clone(),
                },
                Does::Drop(ordinal) => EditOp::Drop {
                    mid: at(*ordinal).mid.clone(),
                    part: None,
                },
                Does::DropPart(ordinal, part) => EditOp::Drop {
                    mid: at(*ordinal).mid.clone(),
                    part: Some(part.clone()),
                },
                Does::Trim(ordinal) => {
                    let entry = at(*ordinal);
                    let part = entry
                        .parts
                        .iter()
                        .find(|part| {
                            matches!(
                                part.body,
                                cortexkit_role_compaction::part::PartBody::Tool(_)
                            )
                        })
                        .unwrap();
                    EditOp::Replace {
                        mid: entry.mid.clone(),
                        part: part.id.clone(),
                        field: "output".into(),
                        value: json!("trimmed"),
                        expect: part.digest.clone(),
                    }
                }
                Does::InsertBefore(ordinal) => EditOp::Insert {
                    at: InsertAt::Before(at(*ordinal).mid.clone()),
                    message: InsertedMessage::new(
                        format!("summary-{ordinal}"),
                        cortexkit_role_compaction::read::Role::User,
                        vec![format!("What came before {ordinal}.")],
                    ),
                },
            };
            let since = earlier
                .iter()
                .find(|(earlier, _)| earlier == does)
                .map_or(version, |(_, since)| *since);
            Edit::new(since, op)
        });
        View::seal(version, edits.collect())
    }

    /// Records `view` as the accepted one, as `session.apply_view` does once its check passed.
    async fn accept(&mut self, view: View) {
        self.try_accept(view).await.unwrap();
    }

    async fn try_accept(&mut self, view: View) -> Result<(), SessionError> {
        let received = ReceivedView::from(view);
        let record = {
            let state = self.views.state.lock().await;
            crate::compaction::view_record(state.latest_received(), &received, None).unwrap()
        };
        self.session.append(&[record], true).await?;
        let mut state = self.views.state.lock().await;
        state.restore_accepted(received).unwrap();
        Ok(())
    }

    async fn applied(&self) -> Option<u64> {
        self.views
            .state
            .lock()
            .await
            .applied()
            .map(|view| view.version)
    }

    async fn append(&mut self, record: Record) {
        self.session.append(&[record], true).await.unwrap();
    }

    /// Runs `run` with `input`, the model answering `steps`, and gives the requests it was sent.
    async fn run(&mut self, run: &str, input: Vec<Value>, steps: Steps) -> Vec<CallOptions> {
        self.run_as(run, input, steps, "m", true).await
    }

    async fn run_as(
        &mut self,
        run: &str,
        input: Vec<Value>,
        steps: Steps,
        model: &str,
        contract: bool,
    ) -> Vec<CallOptions> {
        let (ran, sent) = self.try_run(run, input, steps, model, contract).await;
        ran.unwrap_or_else(|error| panic!("{run}: {error:?}"));
        sent
    }

    /// Runs `run`, which may fail, and gives the requests it was sent before it did.
    async fn try_run(
        &mut self,
        run: &str,
        input: Vec<Value>,
        steps: Steps,
        model: &str,
        contract: bool,
    ) -> (Result<(), LoopError>, Vec<CallOptions>) {
        // A run whose last answer calls a tool ends once the call has its result.
        let count = steps.len();
        let provider = self.provider(&steps);
        let mut request = json!({
            "model": {"provider_module_id": "stub", "model_id": model},
            "input": input,
            "stop_when": [{"type": "step_count", "n": count}],
            "context_limit": 1_000_000,
        });
        if self.offers_read {
            request["tools"] = json!(manifest().tools);
            request["policy_allowed"] = json!(["read"]);
        }
        let request: SubmissionRequest = serde_json::from_value(request).unwrap();
        let mut request = broca_core::RunRequest::from_submission(
            request,
            RunId(run.into()),
            bind(),
            broca_protocol::SubmissionId(String::new()),
        );
        let control = broca_core::RunControl {
            cancel: Some(Default::default()),
            manifest: contract.then(manifest),
            admitted_context_limit: Some(1_000_000),
            new_log_compaction_plan_version: contract
                .then_some(v2::conditions::RECORDED_PLAN_VERSION),
            ..Default::default()
        };
        let mut admission = crate::admit::admission(
            &mut request,
            &control,
            &provider,
            Writer::operations(&self.session),
            Some(1_000),
        )
        .unwrap();
        admission.render_config = Arc::new(self.config.clone());
        let tools = StubToolPlane::new().with_canned_text("read", "fn main() {}");
        let now = || 1_000;
        let seams = seams(&provider, &tools, &self.plane, &self.views, &now);
        NEVER_SEALS.with(|never| never.set(!self.seals));
        let ran = crate::run::run(&mut self.session, &mut self.parts, admission, &seams).await;
        NEVER_SEALS.with(|never| never.set(false));
        drop(seams);
        (ran.map(|_| ()), provider.calls())
    }

    fn provider(&self, steps: &[Step]) -> StubProvider {
        let config = crate::repetition::provider_config(&self.config).into_owned();
        let frozen: FrozenRenderConfig = serde_json::from_value(config.clone()).unwrap();
        StubProvider::new(steps.iter().map(Step::events).collect())
            .with_render_config(config)
            .with_prefix_bound_reasoning(frozen.family_id.thinking_is_prefix_bound())
    }

    /// Continues the chat's unfinished run, the model answering `steps`.
    async fn resume(&mut self, steps: Steps) -> Vec<CallOptions> {
        let provider = self.provider(&steps);
        let tools = StubToolPlane::new().with_canned_text("read", "fn main() {}");
        let now = || 1_000;
        let seams = seams(&provider, &tools, &self.plane, &self.views, &now);
        NEVER_SEALS.with(|never| never.set(!self.seals));
        let ran = crate::run::resume(&mut self.session, &self.parts, &seams).await;
        NEVER_SEALS.with(|never| never.set(false));
        ran.unwrap();
        drop(seams);
        provider.calls()
    }
}

/// Refuses a call whose path is under `refused/`, before it is sent.
struct ByPath;

#[async_trait]
impl broca_core::capability::ApprovalPolicy for ByPath {
    async fn decide(&self, call: &ToolCall) -> broca_protocol::ApprovalResponse {
        let tool_call_id = call.tool_call_id.clone();
        match call.input.parse()["path"].as_str() {
            Some(path) if path.starts_with("refused/") => broca_protocol::ApprovalResponse::Deny {
                tool_call_id,
                reason: "not this path".into(),
            },
            _ => broca_protocol::ApprovalResponse::Allow { tool_call_id },
        }
    }
}

fn seams<'a>(
    provider: &'a StubProvider,
    tools: &'a StubToolPlane,
    plane: &'a Scripted,
    views: &Arc<v2::session::Session>,
    now_ms: &'a (dyn Fn() -> u64 + Send + Sync),
) -> Seams<'a, StubProvider, StubToolPlane> {
    Seams {
        ordered: None,
        steer_yields: None,
        provider,
        tools,
        bind: bind(),
        out: None,
        cancel: Default::default(),
        stop: Default::default(),
        held: None,
        approval: &ByPath,
        hook_plane: None,
        now_ms,
        session_address: None,
        compaction_plane: Some(plane),
        compaction_session: Some(Arc::clone(views)),
        compaction_changes: true,
        keep_warm: None,
        account_reports: None,
        max_same_account_wait: Default::default(),
        auth_selection: None,
        step_progress: None,
        accepting_drain: None,
        model_call_ready: None,
        shutdown_seal: None,
        pause_for_auth_at_start: None,
        account_continue: None,
    }
}

fn manifest() -> Arc<broca_records::record::PlanManifest> {
    Arc::new(broca_records::record::PlanManifest {
        route_providers: Vec::new(),
        rich_ui: None,
        plan: broca_records::record::OpaqueJson::from_json_text(
            json!({"compaction_item": {"provider": "compactor", "preset": "head", "params": {}}})
                .to_string(),
        )
        .unwrap(),
        plan_identity: "plan-1".into(),
        composition_digest: "composition".into(),
        tools: Arc::new(vec![serde_json::from_value(json!({
            "name": "read",
            "description": "Reads a file.",
            "input_schema": {"type": "object", "properties": {"path": {"type": "string"}}},
        }))
        .unwrap()]),
        system_text: "You are a careful agent.".into(),
        system_digest: "system".into(),
        join_version: 1,
        role_versions: Default::default(),
        fetches: vec![],
        declarations: vec![],
    })
}

/// One model answer: its content, which ends the run when it calls no tool. With no content the
/// model refuses the request as too long.
#[derive(Clone)]
struct Step(Vec<ContentBlock>);

type Steps = Vec<Step>;

impl Step {
    fn events(&self) -> Vec<NormalizedEvent> {
        if self.0.is_empty() {
            let error = json!({
                "class": "context_overflow", "message": "prompt is too long", "status": 400,
            });
            return vec![NormalizedEvent::Control(ProviderControl::Error {
                error: serde_json::from_value(error).unwrap(),
                retries_used: 0,
            })];
        }
        let calls = self
            .0
            .iter()
            .any(|block| matches!(block, ContentBlock::ToolCall(_)));
        let usage = Usage {
            input_tokens: Some(1_000),
            output_tokens: Some(10),
            ..Usage::default()
        };
        [
            ProviderControl::AttemptFinished { attempt: attempt() },
            ProviderControl::AssistantMessage {
                message: AssistantMessage {
                    message_id: MessageId("provider".into()),
                    content: self.0.clone(),
                },
            },
            ProviderControl::Finished {
                usage,
                finish_reason: if calls {
                    FinishReason::ToolCalls
                } else {
                    FinishReason::Stop
                },
                retries_used: 0,
            },
        ]
        .map(NormalizedEvent::Control)
        .to_vec()
    }
}

fn attempt() -> ModelAttempt {
    serde_json::from_value(json!({
        "attempt": 0,
        "request_body_len": 10,
        "request_body_sha256": "0".repeat(64),
        "http_status": 200,
        "response_body_len": 0,
        "response_body_sha256": "0".repeat(64),
        "outcome": AttemptOutcome::Complete,
        "ts_ms": 1_000,
        "sent_at_ms": 1_000,
    }))
    .unwrap()
}

fn text(text: impl Into<String>) -> ContentBlock {
    ContentBlock::Text {
        text: text.into().into(),
    }
}

/// Thinking the model `signs`, or shows unsigned.
fn thinking(name: &str, signs: bool) -> ContentBlock {
    ContentBlock::Reasoning {
        text: format!("thinking {name}").into(),
        signature: signs.then(|| format!("signature-{name}").into()),
    }
}

fn call(id: &str, path: &str) -> ContentBlock {
    ContentBlock::ToolCall(ToolCall {
        thought_signature: None,
        provider_state: None,
        tool_call_id: ToolCallId(id.into()),
        tool_name: "read".into(),
        input: json!({"path": path}).into(),
    })
}

fn person(text: &str) -> Value {
    json!({"role": "user", "content": [{"type": "text", "text": text}]})
}

/// The bytes `opts` renders to under the frozen config `config`.
fn body(config: &Value, opts: &CallOptions) -> String {
    let frozen: FrozenRenderConfig =
        serde_json::from_value(crate::repetition::provider_config(config).into_owned()).unwrap();
    let family = broca_provider::registry::wire_family(frozen.family_id);
    String::from_utf8(family.render(&frozen, opts)).unwrap()
}

/// `message` as one that never had what a seal removes.
fn never_had(message: &mut Message) {
    let content = std::mem::take(&mut message.content);
    message.content = content
        .into_iter()
        .filter_map(|block| match block {
            ContentBlock::RedactedReasoning { .. } => None,
            ContentBlock::Reasoning { text, .. } => Some(ContentBlock::Reasoning {
                text,
                signature: None,
            }),
            ContentBlock::TextWithState { text, .. } => {
                (!text.is_empty()).then_some(ContentBlock::Text { text })
            }
            ContentBlock::ToolCall(mut call) => {
                call.thought_signature = None;
                Some(ContentBlock::ToolCall(call))
            }
            block => Some(block),
        })
        .collect();
}

impl Chat {
    /// The ordinals of the sealed messages a seal removed something from.
    async fn pruned(&self) -> Vec<u64> {
        let window = self.window_start();
        let sealed = self.session.entries(1, window as usize - 1).await.unwrap();
        sealed
            .iter()
            .filter(|entry| entry.ordinal < window && entry.pruned)
            .map(|entry| entry.ordinal)
            .collect()
    }
}

/// Asserts that the sealed chat's request `got` is the request `want` of the chat that never
/// sealed, without what a seal removed from the messages `pruned`, and with the cutoff of signed
/// reasoning at `floor`.
fn same_request(
    context: &str,
    config: &Value,
    got: &CallOptions,
    want: &CallOptions,
    pruned: &[u64],
    floor: Option<u64>,
) {
    assert_eq!(got.render_episodes.signed_floor, floor, "{context}: cutoff");
    let mut want = want.clone();
    for message in &mut want.prompt {
        if message
            .ordinal
            .is_some_and(|position| pruned.contains(&(position + 1)))
        {
            never_had(message);
        }
    }
    same_messages(context, &got.prompt, &want.prompt);
    let mut history = (*want.render_episodes).clone();
    history.signed_floor = floor;
    want.render_episodes = Arc::new(history);
    assert_eq!(body(config, got), body(config, &want), "{context}: bytes");
}

/// Asserts that `got` are the messages `want`, naming the first that differs.
fn same_messages(context: &str, got: &[Message], want: &[Message]) {
    let ordinals =
        |prompt: &[Message]| -> Vec<_> { prompt.iter().map(|message| message.ordinal).collect() };
    assert_eq!(ordinals(got), ordinals(want), "{context}: messages");
    for (got, want) in got.iter().zip(want) {
        assert_eq!(got, want, "{context}: message {:?}", got.ordinal);
    }
}

/// A Claude model's frozen render config, which `binds` signed thinking to the history before it.
fn anthropic(binds: bool) -> Value {
    let mut config = broca_provider::families::anthropic_frozen_config("m");
    config.renderer_version = broca_provider::families::ANTHROPIC_RENDERER_VERSION;
    config.preserved_reasoning = Some(binds);
    frozen(&config)
}

/// The example of messages 1 to 8, four exchanges, under views that cut at 2, at 6 and then at 2
/// again, or not at all: the last request holds the messages after the last view's cut.
#[tokio::test]
async fn a_view_whose_cut_goes_back_sends_the_messages_after_it_again() {
    for third in [Some(2), None] {
        let mut chats = Chat::pair(&anthropic(false)).await;
        for n in 1..=3 {
            for chat in &mut chats {
                chat.run(
                    &format!("r{n}"),
                    vec![person("go")],
                    vec![Step(vec![text("done")])],
                )
                .await;
            }
        }
        for (version, cut) in [(1, Some(2)), (2, Some(6)), (3, third)] {
            let mut sent = Vec::new();
            for chat in &mut chats {
                let does: Vec<_> = cut.into_iter().map(Does::Cut).collect();
                let view = chat.view(version, &does, &[]).await;
                chat.accept(view).await;
                let steps = vec![Step(vec![text(format!("answer {version}"))])];
                let run = format!("v{version}");
                sent.push(chat.run(&run, vec![person("on")], steps).await);
                assert_eq!(chat.applied().await, Some(version));
            }
            let context = format!("{third:?}, view {version}");
            same_request(
                &context,
                &anthropic(false),
                &sent[0][0],
                &sent[1][0],
                &[],
                None,
            );
            let first = sent[0][0].prompt.iter().find_map(|message| message.ordinal);
            assert_eq!(first, Some(cut.unwrap_or(0)), "{context}");
        }
        assert_eq!(chats[0].window_start(), 7, "what was sealed stays sealed");
        assert_eq!(chats[1].window_start(), 1);
    }
}

/// Drops the signed parts `does` would leave signed over another history than the one they were
/// written after, as a compaction provider has to on a model that binds them. A provider judges
/// them by the entries it was served and the cutoff it was told, which differ between a chat that
/// sealed, `chats`' first, and one that never did: a removed signature isn't served, and only the
/// sealed chat's cutoff, `floor`, moves. The view is made valid for each, so that each applies it.
async fn with_signed_dropped(
    chats: &[Chat],
    floor: Option<u64>,
    does: &mut Vec<Does>,
    version: u64,
    before: &[(Does, u64)],
) {
    use cortexkit_compaction_view::rules::{for_model, invalid_signed_parts, Floor};
    let rules = for_model("m", Some(true));
    let mut read = Vec::new();
    for chat in chats {
        read.push(chat.entries().await);
    }
    loop {
        let mut invalid = Vec::new();
        for ((chat, entries), floor) in chats.iter().zip(&read).zip([floor, None]) {
            let ordinal_of = |mid: &str| {
                let found = entries.iter().find(|entry| entry.mid == mid);
                found.unwrap().ordinal
            };
            let through = floor.map(|floor| entries[floor as usize - 1].mid.clone());
            let floor = through.as_deref().map_or(Floor::none(), Floor::through);
            let view = chat.view_over(entries, version, does, before);
            for (mid, part) in invalid_signed_parts(entries, &view.edits, &rules, floor) {
                let drop = Does::DropPart(ordinal_of(&mid), part);
                if !invalid.contains(&drop) {
                    invalid.push(drop);
                }
            }
        }
        if invalid.is_empty() {
            return;
        }
        does.extend(invalid);
    }
}

/// The view `version` that cuts through `cut`, or nowhere, for each of `chats`: with the signed
/// parts dropped that a model binding them wouldn't accept, for the cutoff `floor`.
async fn cutting(chats: &[Chat], version: u64, cut: Option<u64>, floor: Option<u64>) -> Vec<View> {
    let mut does: Vec<Does> = cut.into_iter().map(Does::Cut).collect();
    with_signed_dropped(chats, floor, &mut does, version, &[]).await;
    let mut views = Vec::new();
    for chat in chats {
        views.push(chat.view(version, &does, &[]).await);
    }
    views
}

/// `chats` after three exchanges, which `answer` gives the model's replies of, and two views that
/// cut through message 2 and then through message 6, each applied by a run of one exchange. In the
/// sealing chat the first six messages are sealed.
async fn cut_twice(chats: &mut [Chat], answer: impl Fn(&str) -> Vec<ContentBlock>) {
    for run in ["r1", "r2", "r3"] {
        for chat in chats.iter_mut() {
            chat.run(run, vec![person("go")], vec![Step(answer(run))])
                .await;
        }
    }
    for (version, cut) in [(1, 2), (2, 6)] {
        let views = cutting(chats, version, Some(cut), None).await;
        for (chat, view) in chats.iter_mut().zip(views) {
            chat.accept(view).await;
            let run = format!("v{version}");
            chat.run(&run, vec![person("on")], vec![Step(answer(&run))])
                .await;
            assert_eq!(chat.applied().await, Some(version));
        }
    }
}

/// The step that applies a view going back logs it once, with how many messages came back. The
/// messages are kept while a view in force needs them, and go when one cuts them again.
#[tokio::test]
async fn messages_that_come_back_are_logged_once_and_let_go_when_cut_again() {
    let logs = broca_test_support::LogCapture::new();
    let told = || -> Vec<_> {
        let events = logs.events().into_iter();
        events
            .filter(|event| event.message().contains("brings back"))
            .map(|event| {
                assert_eq!(event.level, tracing::Level::INFO);
                assert_eq!(event.fields["session"], "s1");
                let field = |name: &str| event.fields[name].clone();
                (field("view_version"), field("messages"))
            })
            .collect()
    };
    let mut chat = Chat::new(true, &anthropic(false), false).await;
    let answer = |run: &str| vec![text(format!("done {run}"))];
    let kept = |chat: &Chat| {
        let kept = chat.session.sealed_derived();
        let kept = kept.and_then(|kept| kept.downcast::<SealedTranscript>().ok());
        let kept = kept.expect("the open session keeps what it read");
        let parts = kept.0.lock().unwrap();
        parts.by_ordinal.keys().copied().collect::<Vec<_>>()
    };
    logs.scope_future(async {
        cut_twice(std::slice::from_mut(&mut chat), answer).await;
        assert_eq!(told(), [], "cuts that go forward bring nothing back");
        for (version, cut, held) in [
            (3, Some(2), (2..=6).collect::<Vec<_>>()),
            (4, None, (1..=6).collect()),
            (5, Some(8), vec![]),
        ] {
            let does: Vec<_> = cut.into_iter().map(Does::Cut).collect();
            let view = chat.view(version, &does, &[]).await;
            chat.accept(view).await;
            for run in ["first", "second"] {
                let run = format!("{run} {version}");
                let steps = vec![Step(vec![call(&run, "a.rs")]), Step(answer(&run))];
                chat.run(&run, vec![person("on")], steps).await;
            }
            let first = crate::compaction::first_sent_ordinal(
                &chat.session.conversation,
                &chat.session.operations,
            );
            assert_eq!(
                first,
                cut.unwrap_or(0) + 1,
                "the first message view {version} sends"
            );
            let kept = kept(&chat);
            assert!(kept
                .iter()
                .all(|ordinal| *ordinal >= 6 || held.contains(ordinal)));
            assert!(
                held.iter().all(|ordinal| kept.contains(ordinal)),
                "{kept:?}"
            );
        }
    })
    .await;
    let expected = [("3", "4"), ("4", "2")].map(|(a, b)| (a.to_owned(), b.to_owned()));
    assert_eq!(told(), expected);
}

/// A step that can't read the messages a view brings back fails, and sends no request without
/// them.
#[tokio::test]
async fn a_step_that_cannot_read_the_messages_that_come_back_sends_nothing() {
    let mut chat = Chat::new(true, &anthropic(false), false).await;
    cut_twice(std::slice::from_mut(&mut chat), |run| {
        vec![text(format!("done {run}"))]
    })
    .await;
    let view = chat.view(3, &[Does::Cut(2)], &[]).await;
    let mut chat = chat.opened(chat.backend).await;
    chat.accept(view).await;
    let mut damaged = 0;
    for name in chat.backend.object_names(&addr()) {
        if name.ends_with("/t") {
            chat.backend.set_object(&addr(), &name, vec![0; 64]);
            damaged += 1;
        }
    }
    assert!(damaged > 0);
    let steps = vec![Step(vec![text("never")])];
    let (ran, sent) = chat
        .try_run("last", vec![person("on")], steps, "m", true)
        .await;
    assert!(ran.is_err(), "{ran:?}");
    assert!(sent.is_empty());
}

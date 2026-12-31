//! How each tool call ended, as the live event and both saved reads tell it, driven through the
//! real actor by a scripted provider.
//!
//! Expected values are written out as literals. The live event and the reads take a call's
//! outcome from the same stored fact, so two surfaces agreeing doesn't show that either is right.

use super::*;
use broca_core::tool_plane::BatchCtx;
use broca_protocol::content::{
    AssistantMessage, ContentBlock, FinishReason, ToolCall, ToolOutputPart,
};
use broca_protocol::{ApprovalResponse, MessageId, ProviderControl, Usage};
use broca_session_store::record::{Record, ToolOutcome};
use cortexkit_role_llm_runner::live::{LiveEvent, ToolFinished};
use std::collections::{HashMap, HashSet};
use std::sync::atomic::AtomicU64;
use std::sync::Mutex;

use super::super::super::subscribe_tests::{resume, resume_wire};
use crate::actor::{CancelOutcome, SendPlan, SubscribeOutcome};
use crate::fanout::{Delivery, FromCursor};
use broca_protocol::caller::ControlUnit;

mod activity;
mod durability;
mod early_results;
mod held_calls;
mod hooks_first;
mod module_hooks;
mod older_records;
mod one_barrier;
mod one_end;
mod outcomes;
mod refused;
mod repeated_ids;
mod replays;
mod scope_end;
mod unchanged;

/// The script's clock starts far past the wall clock, so no time an actor stamps itself can be
/// the newest one a session holds.
pub(super) const T: u64 = 4_000_000_000_000;

/// The one image the scripted provider returns, 3,592 bytes long.
const IMAGE: &[u8] =
    include_bytes!("../../../../../broca-provider/examples/media-live/fixtures/image.png");

/// What the scripted provider answers one call with.
#[derive(Clone)]
pub(super) enum Answer {
    Text(&'static str),
    Error(ToolOutput),
    /// A result cut at intake: what the cut kept, and what it left out.
    Cut(String, broca_protocol::content::ResultCut),
    Denied(&'static str),
    /// Two copies of [`IMAGE`] and nothing else.
    Images,
    /// Sent, with no usable answer.
    Lost,
    /// Handed back with this interim content; the provider still owes its own answer.
    Yielded(&'static str),
    /// Refused by the provider that received it, with this message, which its detail repeats.
    Refused(&'static str),
    /// [`IMAGE`] between two texts.
    Around(&'static str, &'static str),
    /// Held until its late result arrives.
    Held,
    /// Not sent: the scope of its run ended and didn't come back.
    ScopeGone,
}

/// The scripted provider, approval policy, hooks and clock of one run. A call is scripted by its
/// id; what a hook or the policy does with it follows its tool's name.
#[derive(Default)]
pub(crate) struct Script {
    now: AtomicU64,
    answers: HashMap<&'static str, Answer>,
    /// Calls that wait, once sent, until the test lets them answer.
    gates: HashMap<&'static str, Notify>,
    sent: Mutex<HashSet<String>>,
    /// The id and key of each call the provider was sent, in the order it was sent them.
    dispatched: Mutex<Vec<(String, Option<String>)>>,
    /// Said when the provider hears that the batch's calls are all in, and waited for before the
    /// batch closes.
    close: Option<(Notify, Notify)>,
    /// Said when a call of the tool `cut_in_hook` reaches its hook, which never answers.
    in_hook: Notify,
    unavailable: bool,
    /// What the script answers for a tool's result, as the hook provider of a plan that asks one.
    post_tool: hooks_first::PostTool,
    /// The hook providers of a plan of [`module_hooks`], which then answer every hook call.
    modules: std::sync::OnceLock<Arc<module_hooks::Modules>>,
}

impl Script {
    pub(super) fn new(answers: &[(&'static str, Answer)], gated: &[&'static str]) -> Self {
        Self {
            now: T.into(),
            answers: answers.iter().cloned().collect(),
            gates: gated.iter().map(|id| (*id, Notify::new())).collect(),
            ..Self::default()
        }
    }

    pub(super) fn now_ms(&self) -> u64 {
        self.now.load(Ordering::SeqCst)
    }

    /// Moves the clock to `T + ms`.
    fn at(&self, ms: u64) {
        self.now.store(T + ms, Ordering::SeqCst);
    }

    fn let_answer(&self, id: &str) {
        self.gates[id].notify_one();
    }

    /// Waits until the answers of a step's calls are all in, with the step's batch still open.
    async fn batch_full(&self) {
        let (reached, _) = self
            .close
            .as_ref()
            .expect("the script holds its batches open");
        broca_test_support::wait_for("every answer is in", reached.notified(), String::new).await;
    }

    /// Lets the batch [`Self::batch_full`] waited for close.
    fn close_batch(&self) {
        self.close.as_ref().unwrap().1.notify_one();
    }

    async fn all_sent(&self, ids: &[&str]) {
        broca_test_support::wait_until("the calls are sent", || async {
            let sent = self.sent.lock().unwrap();
            match ids.iter().all(|id| sent.contains(*id)) {
                true => Ok(()),
                false => Err(format!("{sent:?}")),
            }
        })
        .await;
    }

    /// The schema every scripted tool is dispatched against: a read shows it as
    /// [`served_pin`] of the tool's name.
    pub(super) fn schema_pin(&self) -> broca_records::record::DispatchSchemaPin {
        broca_records::record::DispatchSchemaPin {
            schema_digest: "b".repeat(64),
            semantics: 1,
            major: Some(3),
        }
    }

    /// `answer` with the data that the script's provider sends beside every text.
    pub(super) fn with_data(&self, answer: DispatchResult) -> DispatchResult {
        let data = self.post_tool.data();
        match answer {
            DispatchResult::Completed(result) => DispatchResult::Completed(result.with_data(data)),
            DispatchResult::Yielded { result, carrier } => DispatchResult::Yielded {
                result: result.with_data(data),
                carrier,
            },
            other => other,
        }
    }

    /// Where the whole text of cut results goes, for a test that saves it.
    pub(super) fn output_folder(&self) -> Option<broca_core::saved_output::OutputFolder> {
        self.post_tool.output_folder()
    }

    pub(super) fn note_dispatch(&self, call: &ToolCall, key: Option<&str>) {
        self.dispatched
            .lock()
            .unwrap()
            .push((call.tool_call_id.0.clone(), key.map(str::to_owned)));
    }

    /// The key the provider was sent the call `id` with. It is sent each id once at most.
    fn sent_key(&self, id: &str) -> String {
        let dispatched = self.dispatched.lock().unwrap();
        let mut keys = dispatched.iter().filter(|(sent, _)| sent == id);
        let (_, key) = keys.next().expect("the call was sent");
        assert!(keys.next().is_none(), "`{id}` was sent twice");
        key.clone().expect("a call is sent with its key")
    }

    pub(super) fn batch_started(&self) -> Result<(), ToolPlaneError> {
        match self.unavailable {
            true => Err(ToolPlaneError::Unavailable("scripted".into())),
            false => Ok(()),
        }
    }

    pub(super) async fn batch_finished(&self) {
        if let Some((reached, release)) = &self.close {
            reached.notify_one();
            release.notified().await;
        }
    }

    /// The scripted answer to `call`, or `None` for a call the provider holds.
    pub(super) async fn answer(&self, ctx: &BatchCtx, call: &ToolCall) -> Option<DispatchResult> {
        let id = call.tool_call_id.0.as_str();
        self.sent.lock().unwrap().insert(id.to_owned());
        if let Some(gate) = self.gates.get(id) {
            gate.notified().await;
        }
        let done = |output: ToolOutput| ToolResult {
            tool_call_id: call.tool_call_id.clone(),
            is_error: matches!(output, ToolOutput::Error { .. } | ToolOutput::Denied { .. }),
            output,
            cut: None,
            provider_error_code: None,
            refused: false,
        };
        let text = |text: &str| done(ToolOutput::Text { text: text.into() });
        Some(match &self.answers[id] {
            Answer::Text(answer) => DispatchResult::Completed(text(answer).into()),
            Answer::Error(output) => DispatchResult::Completed(done(output.clone()).into()),
            Answer::Cut(kept, cut) => DispatchResult::Completed(
                ToolResult {
                    cut: Some(*cut),
                    ..text(kept)
                }
                .into(),
            ),
            Answer::Denied(reason) => DispatchResult::Completed(
                done(ToolOutput::Denied {
                    reason: (*reason).into(),
                })
                .into(),
            ),
            Answer::Images => {
                let capture = ctx.media_capture.as_ref().expect("the run captures media");
                let mut parts = Vec::new();
                for _ in 0..2 {
                    let media = capture
                        .capture(
                            &ctx.batch_id,
                            &call.tool_call_id,
                            IMAGE.to_vec(),
                            "image/png".into(),
                        )
                        .await
                        .expect("the image is valid");
                    parts.push(ToolOutputPart::Media { media });
                }
                DispatchResult::Completed(done(ToolOutput::Parts { parts }).into())
            }
            Answer::Lost => DispatchResult::SentButOutcomeUnknown {
                reason: "no reply came".into(),
            },
            Answer::Yielded(interim) => DispatchResult::Yielded {
                result: text(interim).into(),
                carrier: "tools".into(),
            },
            Answer::Refused(message) => DispatchResult::Refused {
                result: done(ToolOutput::error(*message)).into(),
                code: "tool_major_changed".into(),
                detail: json!({
                    "provider": "tools",
                    "refusal": {"tool": call.tool_name, "message": message},
                }),
            },
            Answer::Around(before, after) => {
                let capture = ctx.media_capture.as_ref().expect("the run captures media");
                let media = capture
                    .capture(
                        &ctx.batch_id,
                        &call.tool_call_id,
                        IMAGE.to_vec(),
                        "image/png".into(),
                    )
                    .await
                    .expect("the image is valid");
                let text = |text: &str| ToolOutputPart::Text { text: text.into() };
                let parts = vec![text(before), ToolOutputPart::Media { media }, text(after)];
                DispatchResult::Completed(done(ToolOutput::Parts { parts }).into())
            }
            Answer::ScopeGone => DispatchResult::ScopeDrained {
                reason: "scope_not_live".into(),
                sent: false,
            },
            Answer::Held => return None,
        })
    }
}

#[async_trait]
impl ApprovalPolicy for Script {
    async fn decide(&self, call: &ToolCall) -> ApprovalResponse {
        let tool_call_id = call.tool_call_id.clone();
        match call.tool_name.as_str() {
            "forbidden" => ApprovalResponse::Deny {
                tool_call_id,
                reason: "not allowed".into(),
            },
            _ => ApprovalResponse::Allow { tool_call_id },
        }
    }
}

#[async_trait]
impl broca_core::HookPlane for Script {
    async fn hook(
        &self,
        provider: &str,
        _: &BindIdentity,
        scope: Option<&broca_protocol::SessionScope>,
        call: broca_core::hooks::HookCall,
    ) -> Result<broca_core::hooks::HookAnswer, broca_core::HookUnavailable> {
        use broca_core::hooks::{HookAnswer, Subject};
        if let Some(modules) = self.modules.get() {
            return modules.answer(provider, call).await;
        }
        if let Subject::PostTool {
            blocks, structured, ..
        } = call.subject
        {
            return Ok(self.post_tool.answer(blocks, structured, scope).await);
        }
        let Subject::PreTool { tool, .. } = &call.subject else {
            return Ok(HookAnswer::Pass);
        };
        match tool.as_str() {
            "vetoed" => Ok(HookAnswer::Deny {
                text: "hook refuses".into(),
            }),
            "hook_down" => Err(broca_core::HookUnavailable),
            "cut_in_hook" => {
                self.in_hook.notify_one();
                std::future::pending().await
            }
            _ => Ok(HookAnswer::Pass),
        }
    }
}

/// [`Script::schema_pin`] as it is served for a call dispatched to `tool`.
fn served_pin(tool: &str) -> String {
    format!("tp2:{tool}:{}:3", "b".repeat(64))
}

/// The tools the scripted plan offers. A call to any other tool fails validation.
const TOOLS: [&str; 6] = [
    "read",
    "say",
    "forbidden",
    "vetoed",
    "hook_down",
    "cut_in_hook",
];

/// A plan offering [`TOOLS`], whose one hook provider is asked about each call before it is sent
/// and refuses it when it can't be reached. The provider of the tools may send notices. With
/// `sequential`, no two calls run at once.
fn plan(sequential: bool) -> SendPlan {
    let subscriptions = json!([{
        "hook": "pre_tool", "phase": "validate", "ops": [],
        "on_unavailable": "refuse", "budget_ms": 30_000,
    }]);
    let mut plan = super::super::refresh::plan("do work", &TOOLS, None, None);
    plan["senders"] = json!([{"module": "tools", "idle_start": true}]);
    plan["step_transform_items"] = json!([
        {"provider": "hooks", "preset": "default", "params": {}, "subscriptions": subscriptions}
    ]);
    let mut manifest = super::super::refresh::manifest(&plan, "first");
    manifest.declarations = vec![broca_records::record::FrozenDeclaration {
        provider: "hooks".into(),
        answer: broca_records::record::OpaqueJson::from_json_text(
            json!({"subscriptions": subscriptions}).to_string(),
        )
        .unwrap(),
    }];
    if sequential {
        for tool in Arc::make_mut(&mut manifest.tools) {
            tool.execution_mode = broca_protocol::ExecutionMode::Sequential;
        }
    }
    SendPlan {
        identity: "first".into(),
        manifest: Some(Arc::new(manifest)),
        model_check: None,
    }
}

/// A send that takes its tools from [`plan`] and stops at `stop_when`.
fn planned_request(stop_when: Value) -> SubmissionRequest {
    let mut request = request("hello");
    request.tools = None;
    request.policy_allowed = Default::default();
    request.stop_when = serde_json::from_value(stop_when).unwrap();
    request.on_restart = Some(broca_protocol::request::OnRestart::Resume);
    request
}

/// A model step that makes each of `calls`, an id and a tool's name.
fn calls_step(calls: &[(&str, &str)]) -> Vec<NormalizedEvent> {
    let content = calls
        .iter()
        .map(|(id, tool)| {
            ContentBlock::ToolCall(ToolCall {
                thought_signature: None,
                provider_state: None,
                tool_call_id: ToolCallId((*id).into()),
                tool_name: (*tool).into(),
                input: json!({}).into(),
            })
        })
        .collect();
    vec![
        NormalizedEvent::Control(ProviderControl::AssistantMessage {
            message: AssistantMessage {
                message_id: MessageId("calls".into()),
                content,
            },
        }),
        NormalizedEvent::Control(ProviderControl::Finished {
            usage: Usage::default(),
            finish_reason: FinishReason::ToolCalls,
            retries_used: 0,
        }),
    ]
}

/// One call as a surface shows it.
#[derive(Debug, Clone, PartialEq)]
pub(super) struct Seen {
    id: String,
    /// When it finished, its outcome and its size; none of them for a call still open.
    end: Option<(u64, String, u64)>,
    unanswered: Option<String>,
}

/// The call `id`, finished at `T + at`.
fn ended(id: &str, at: u64, outcome: &str, bytes: u64, unanswered: Option<&str>) -> Seen {
    Seen {
        id: id.into(),
        end: Some((T + at, outcome.into(), bytes)),
        unanswered: unanswered.map(str::to_owned),
    }
}

/// The call `id`, still running: no surface says anything about its end.
fn running(id: &str) -> Seen {
    Seen {
        id: id.into(),
        end: None,
        unanswered: None,
    }
}

impl Seen {
    /// What `value`, a `session.read` tool time or a display part, says of its call.
    fn of(value: &Value) -> (Self, Option<String>) {
        let text = |member: &str| value[member].as_str().map(str::to_owned);
        let members = [
            value["finished_at"].as_u64().is_some(),
            text("outcome").is_some(),
            value["output_bytes"].as_u64().is_some(),
        ];
        assert!(
            members.iter().all(|present| *present == members[0]),
            "a call's end is told whole or not at all: {value}"
        );
        let end = members[0].then(|| {
            (
                value["finished_at"].as_u64().unwrap(),
                text("outcome").unwrap(),
                value["output_bytes"].as_u64().unwrap(),
            )
        });
        let seen = Self {
            id: text("tool_call_id").expect("a call names its id"),
            end,
            unanswered: text("unanswered"),
        };
        (seen, text("call_key"))
    }

    /// The same end, without why the call has no answer: a live event doesn't carry that.
    fn live(&self) -> (String, (u64, String, u64)) {
        (self.id.clone(), self.end.clone().expect("the call ended"))
    }
}

/// What the saved reads show of the session's first tool step.
#[derive(Debug, Clone, PartialEq)]
pub(super) struct Shown {
    calls: Vec<Seen>,
    /// The key of each call, by id.
    keys: HashMap<String, Option<String>>,
    /// Whether the message grouping the step's results is there.
    grouped: bool,
}

/// What a `session.read` page and the display page of the same session show, which must be one
/// and the same.
fn shown(read: &Value, display: &Value) -> Shown {
    let read = read["messages"].as_array().unwrap();
    let display = display["messages"].as_array().unwrap();
    let step = read
        .iter()
        .position(|message| message["tool_times"].is_array())
        .expect("the step that made the calls is served");
    let calls: Vec<_> = read[step]["tool_times"]
        .as_array()
        .unwrap()
        .iter()
        .map(Seen::of)
        .collect();
    let parts: Vec<_> = display[step]["row"]["parts"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|part| part["type"] == "tool_call")
        .map(Seen::of)
        .collect();
    assert_eq!(calls, parts, "both reads tell the same ends");
    let grouped = |messages: &[Value]| {
        messages[step + 1..]
            .iter()
            .any(|message| message.to_string().contains(r#""type":"tool_result""#))
    };
    assert_eq!(grouped(read), grouped(display));
    let keys = calls
        .iter()
        .map(|(seen, key)| (seen.id.clone(), key.clone()))
        .collect();
    Shown {
        calls: calls.into_iter().map(|(seen, _)| seen).collect(),
        keys,
        grouped: grouped(read),
    }
}

impl Side {
    /// A side whose provider, policy, hooks and clock follow `script`.
    async fn scripted(cipher: Cipher, script: Script, steps: Vec<Vec<NormalizedEvent>>) -> Self {
        let dir = scratch_dir();
        let key = BindIdentity::new(dir.join("project"), "call-outcomes", "s1");
        let tools = HoldingTools::default();
        assert!(tools.4.set(Arc::new(script)).is_ok());
        Self::at(dir, key, true, cipher, steps, Arc::new(tools), None).await
    }

    fn script(&self) -> &Script {
        self.executor.tools.4.get().expect("a scripted side")
    }

    async fn send_planned(&self, sequential: bool) {
        self.send_planned_as(sequential, None).await;
    }

    async fn send_planned_as(
        &self,
        sequential: bool,
        principal: Option<broca_protocol::BindPrincipal>,
    ) {
        let mut request = planned_request(json!([{"type": "step_count", "n": 9}]));
        request.principal = principal;
        self.send_with_plan(request, sequential).await;
    }

    async fn send_with_plan(&self, request: SubmissionRequest, sequential: bool) {
        let sent = self
            .registry
            .route_submission(
                &self.key,
                crate::session_cmd::ActorSend {
                    opening_agent_id: None,
                    list_wait: Default::default(),
                    session_class: None,
                    retention: None,
                    stop_sequences_named: false,
                    conversation_key: None,
                    title: None,
                    run_id: Some(RunId("r1".into())),
                    request: Box::new(request),
                    kind: RunKind::FreshOrResume,
                    key: SendKey::Minted,
                    skip_materialization: false,
                    delivery: broca_protocol::Delivery::Queue,
                    plan: Some(Box::new(plan(sequential))),
                    order: None,
                },
            )
            .await
            .unwrap();
        assert!(matches!(sent, SendOutcome::Active { .. }), "{sent:?}");
    }

    async fn cancel(&self) {
        assert_eq!(
            self.registry
                .route_cancel(&self.key, RunId("r1".into()))
                .await
                .unwrap(),
            CancelOutcome::Ack
        );
    }

    async fn head(&self) -> Value {
        let head = self
            .registry
            .head_for(&self.key, None, &broca_protocol::SendScope::default())
            .await
            .unwrap();
        serde_json::to_value(head).unwrap()
    }

    /// How far past `T` the head says the session last changed.
    async fn updated(&self) -> u64 {
        self.head().await["updated_at"].as_u64().unwrap() - T
    }

    async fn display(&self, limits: Value) -> Value {
        let mut request = json!({"form": "display"});
        if !limits.is_null() {
            request["limits"] = limits;
        }
        crate::history::read(
            &self.registry,
            &self.key,
            &serde_json::from_value(request).unwrap(),
        )
        .await
        .unwrap()
    }

    async fn shown(&self) -> Shown {
        let read = self
            .registry
            .read(opted_request(&self.key, (None, None), (true, false, false)))
            .await
            .unwrap();
        shown(
            &serde_json::to_value(read).unwrap(),
            &self.display(Value::Null).await,
        )
    }

    /// Checks what both reads show of each call, and whether its step's results are grouped.
    async fn shows(&self, when: &str, calls: &[Seen], grouped: bool) -> Shown {
        let shown = self.shown().await;
        assert_eq!(shown.calls, calls, "{when}");
        assert_eq!(shown.grouped, grouped, "{when}");
        shown
    }

    /// The records the session holds, oldest first.
    async fn records(&self) -> Vec<Record> {
        self.registry
            .store_runtime()
            .unwrap()
            .current_view(&self.key)
            .await
            .unwrap()
            .unwrap()
            .records_from(0)
            .await
            .unwrap()
            .into_iter()
            .map(|(_, record)| record)
            .collect()
    }

    /// The outcomes the session holds, oldest first.
    async fn outcomes(&self) -> Vec<ToolOutcome> {
        self.records()
            .await
            .into_iter()
            .filter_map(|record| match record {
                Record::ToolOutcome(outcome) => Some(outcome),
                _ => None,
            })
            .collect()
    }

    /// The provider's late answer `late` to the call `id` it holds under `key`.
    async fn answers_held(&self, id: &str, key: &str) {
        let synced = self.executor.slots.deposit(
            &self.key,
            &ToolCallId(id.into()),
            key,
            ToolResult {
                tool_call_id: ToolCallId(id.into()),
                output: ToolOutput::Text {
                    text: "late".into(),
                },
                cut: None,
                provider_error_code: None,
                refused: false,
                is_error: false,
            },
        );
        self.registry
            .resume_for_late_result(&self.key)
            .await
            .unwrap();
        broca_test_support::wait_for("the late result is stored", synced, String::new)
            .await
            .unwrap();
    }

    /// Where a `session.read` made now says its reader resumes from.
    async fn read_head(&self) -> FromCursor {
        let read = self
            .registry
            .read(opted_request(&self.key, (None, None), (true, false, false)))
            .await
            .unwrap();
        resume_wire(&read.head.expect("the session has events"))
    }

    async fn closed(&self) {
        broca_test_support::wait_until("the session's actor closes", || async {
            match self.registry.slot_state(&self.key) {
                None => Ok(()),
                Some(state) => Err(state.to_owned()),
            }
        })
        .await;
    }

    /// The session as its storage holds it, with no actor open on it.
    async fn stored(&self) -> Session<broca_session_store::backend::LocalBackend> {
        let runtime = self.registry.store_runtime().unwrap();
        let class = runtime.class_of(&self.key).unwrap().unwrap();
        Session::load(
            broca_session_store::backend::LocalBackend::for_state_root(
                class.store_root(&self.dir),
                &self.dir,
            ),
            broca_session_store::backend::SessionAddr(broca_core::session_addr(&self.key)),
            &crate::store_open::triple(&self.key),
            runtime.deployment(),
        )
        .await
        .unwrap()
    }

    /// Checks that `calls` read the same, and the head stands where it stood, after the session
    /// is opened again by another module and after its records are sealed. `live` leaves first: a
    /// subscriber keeps the session's actor open.
    async fn keeps_after_reopen_and_seal(&self, live: Option<Live>, calls: &[Seen]) {
        drop(live);
        self.closed().await;
        let before = self.head().await["updated_at"].clone();
        let shown = self.shown().await;
        let cold = self.restarted_with_steps(Vec::new()).await;
        assert_eq!(cold.shows("reopened", calls, true).await, shown);
        assert_eq!(cold.head().await["updated_at"], before);
        let mut session = cold.stored().await;
        session.seal(None, 1).await.unwrap();
        session.close().await.unwrap();
        assert_eq!(cold.shows("sealed", calls, true).await, shown);
        assert_eq!(cold.head().await["updated_at"], before);
        assert!(cold.registry.stop_and_seal().await);
    }
}

/// A subscriber to a session's live events, which keeps each call's end.
struct Live {
    deliveries: mpsc::Receiver<Delivery>,
    ends: Vec<ToolFinished>,
    /// The cursor of each end.
    cursors: Vec<broca_core::Cursor>,
    /// Every unit delivered, with its cursor and its event.
    units: Vec<Arc<crate::fanout::ControlEvent>>,
}

impl Live {
    async fn of(side: &Side) -> Self {
        Self::from(side, FromCursor::Start).await
    }

    async fn from(side: &Side, from: FromCursor) -> Self {
        let (sink, deliveries) = mpsc::channel(4096);
        let attached = side
            .registry
            .route_subscribe(&side.key, from, sink)
            .await
            .unwrap();
        assert_eq!(attached, SubscribeOutcome::Attached);
        Self::over(deliveries)
    }

    fn over(deliveries: mpsc::Receiver<Delivery>) -> Self {
        Self {
            deliveries,
            ends: Vec::new(),
            cursors: Vec::new(),
            units: Vec::new(),
        }
    }

    /// Reads on until `done` says so, keeping every call's end on the way.
    async fn until(&mut self, what: &str, done: impl Fn(&Self, Option<&ControlUnit>) -> bool) {
        loop {
            let next = broca_test_support::wait_for(what, self.deliveries.recv(), || {
                format!("ends so far: {:?}", self.ends)
            })
            .await
            .expect("the stream stays open");
            let Some(control) = self.keep(next) else {
                continue;
            };
            if done(self, control.1.as_ref()) {
                return;
            }
        }
    }

    fn keep(&mut self, delivery: Delivery) -> Option<Arc<crate::fanout::ControlEvent>> {
        let Delivery::Control(control) = delivery else {
            return None;
        };
        if let Some(LiveEvent::ToolFinished(end)) = &control.2 {
            self.ends.push(end.clone());
            self.cursors.push(control.0);
        }
        self.units.push(Arc::clone(&control));
        Some(control)
    }

    /// Keeps whatever still arrives until the stream has been quiet for a while.
    async fn settled(&mut self) {
        let quiet = std::time::Duration::from_millis(300);
        while let Ok(Some(delivery)) = tokio::time::timeout(quiet, self.deliveries.recv()).await {
            self.keep(delivery);
        }
    }

    /// Where a subscriber that has every unit delivered so far resumes from.
    fn last(&self) -> FromCursor {
        resume(self.units.last().expect("a unit was delivered").0)
    }

    /// Each end with its cursor, both as a client receives them.
    fn told_at(&self) -> Vec<(Value, Value)> {
        self.cursors
            .iter()
            .map(|cursor| json!(broca_wire::CursorWire::from(*cursor)))
            .zip(self.ends.iter().map(|end| json!(end)))
            .collect()
    }

    /// Waits for `count` ends in all.
    async fn ends(&mut self, count: usize) {
        if self.ends.len() < count {
            self.until("a call's end", |live, _| live.ends.len() == count)
                .await;
        }
        assert_eq!(self.ends.len(), count);
    }

    async fn run_end(&mut self) {
        self.until("the run's end", |_, unit| {
            matches!(unit, Some(ControlUnit::RunFinished { .. }))
        })
        .await;
    }

    /// Checks that the ends told so far are those of `calls`, in the order told, each under the
    /// key the reads give the same call.
    fn told(&self, calls: &[Seen], shown: &Shown) {
        let ends: Vec<_> = self
            .ends
            .iter()
            .map(|end| {
                let at = end.finished_at.expect("a new end has its time");
                (
                    end.tool_call_id.clone(),
                    (at, end.outcome.clone(), end.output_bytes),
                )
            })
            .collect();
        assert_eq!(ends, calls.iter().map(Seen::live).collect::<Vec<_>>());
        for end in &self.ends {
            assert!(end.call_key.is_some(), "{end:?}");
            assert_eq!(end.call_key, shown.keys[&end.tool_call_id], "{end:?}");
        }
    }
}

cipher_tests!(finished_calls_show_their_end_while_a_slower_call_runs);

/// A fast tool and a failing `say` finish out of order, in one millisecond, while a slow call of
/// the same step runs. As soon as each end is told live, the head has moved and both reads tell
/// that end. What they tell never changes: not when the slow call ends, not while the batch waits
/// to close, and not once the session is opened again or sealed.
async fn finished_calls_show_their_end_while_a_slower_call_runs(cipher: Cipher) {
    let mut script = Script::new(
        &[
            ("slow", Answer::Text("done slowly")),
            ("fast", Answer::Text("quick")),
            ("say", Answer::Error(ToolOutput::error("no voice"))),
        ],
        &["slow", "fast", "say"],
    );
    script.close = Some(Default::default());
    let side = Side::scripted(
        cipher,
        script,
        vec![
            calls_step(&[("slow", "read"), ("fast", "read"), ("say", "say")]),
            super::super::super::tests::text_step("last", "done"),
        ],
    )
    .await;
    let mut live = Live::of(&side).await;
    side.send_planned(false).await;
    let script = side.script();
    script.all_sent(&["slow", "fast", "say"]).await;
    side.shows(
        "every call runs",
        &[running("slow"), running("fast"), running("say")],
        false,
    )
    .await;
    assert_eq!(side.updated().await, 0);

    let say = ended("say", 20, "error", 8, None);
    script.at(20);
    script.let_answer("say");
    live.ends(1).await;
    assert_eq!(side.updated().await, 20);
    let shown = side
        .shows(
            "`say` failed",
            &[running("slow"), running("fast"), say.clone()],
            false,
        )
        .await;
    live.told(std::slice::from_ref(&say), &shown);

    let fast = ended("fast", 20, "ok", 5, None);
    script.let_answer("fast");
    live.ends(2).await;
    assert_eq!(
        side.updated().await,
        20,
        "ends in one millisecond share its time"
    );
    let shown = side
        .shows(
            "`fast` answered",
            &[running("slow"), fast.clone(), say.clone()],
            false,
        )
        .await;
    live.told(&[say.clone(), fast.clone()], &shown);

    let slow = ended("slow", 40, "ok", 11, None);
    let all = [slow.clone(), fast.clone(), say.clone()];
    script.at(40);
    script.let_answer("slow");
    let (reached, close) = script.close.as_ref().unwrap();
    broca_test_support::wait_for("every answer is in", reached.notified(), String::new).await;
    live.ends(3).await;
    let shown = side.shows("the batch waits to close", &all, false).await;
    assert_eq!(side.updated().await, 40);
    live.told(&[say.clone(), fast.clone(), slow.clone()], &shown);

    close.notify_one();
    live.run_end().await;
    assert_eq!(
        side.shows("the run ended", &all, true).await.keys,
        shown.keys
    );
    live.told(&[say, fast, slow], &shown);
    side.keeps_after_reopen_and_seal(Some(live), &all).await;
    assert!(side.registry.stop_and_seal().await);
}

use std::sync::{
    atomic::{AtomicBool, AtomicUsize, Ordering},
    Arc, Mutex,
};

use async_trait::async_trait;
use broca_core::{
    BatchCtx, DispatchResult, OutputEvent, Provider, ToolManifest, ToolPlane, ToolPlaneError,
};
use broca_module::executor::{
    ForkCallJob, ForkCallOutcome, RunExecutor, StoreRunEnd, StoreRunError, StoreRunJob,
    StoreRunMode,
};
use broca_protocol::{
    approval::ApprovalResponse,
    provider::ProviderControl,
    request::CallOptions,
    spend_budget::{Period, Scope, SpendLimit, Verdict, VerdictRequest},
    AssistantMessage, BindIdentity, ContentBlock, FinishReason, MessageId, NormalizedEvent,
    SessionScope, StepId, ToolCall, ToolCallId, ToolOutput, ToolResult, Usage,
};
use broca_provider::spec::CostSchedule;
use broca_records::record::AuthSelection;
use broca_session_loop::{
    account_move::{AccountContinue, Answer, Wall},
    spend_limit::{BudgetOwner, BudgetReply, Question, RunBudget},
    writer::Writer,
};
use serde_json::{json, Value};
use tokio::sync::{mpsc, Notify};

#[derive(Default)]
pub(super) struct Script {
    calls: Mutex<Calls>,
    pub queued: Gate,
    pub running: Gate,
    pub release_spend: AtomicBool,
    pub vault_ready: AtomicBool,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub(super) struct Calls {
    pub model: Vec<String>,
    pub tool: Vec<(String, String)>,
    pub spend: Vec<Value>,
    pub releases: Vec<String>,
    pub cards: Vec<String>,
    pub catalogs: Vec<String>,
}

impl Script {
    pub fn calls(&self) -> Calls {
        self.calls.lock().unwrap().clone()
    }
}

#[async_trait]
impl broca_fetch_plan::PlanAdmitter for Script {
    async fn admit(
        &self,
        plan: &broca_fetch_plan::Plan,
        session: &BindIdentity,
        _: Option<&SessionScope>,
    ) -> Result<broca_fetch_plan::Admitted, broca_fetch_plan::Refusal> {
        broca_fetch_plan::admit(
            plan,
            &Catalog {
                script: self,
                digest: &plan.composition_digest,
            },
            session,
            broca_fetch_plan::ADMISSION_DEADLINE,
        )
        .await
    }
}

struct Catalog<'a> {
    script: &'a Script,
    digest: &'a str,
}

#[async_trait]
impl broca_fetch_plan::Fetcher for Catalog<'_> {
    async fn catalog(
        &self,
        provider: &str,
        _: &cortexkit_role_tool_provider::catalog::CatalogRequest,
    ) -> Result<Value, broca_fetch_plan::FetchError> {
        assert_eq!(provider, "fixture-tools");
        self.script
            .calls
            .lock()
            .unwrap()
            .catalogs
            .push(provider.into());
        let schema = json!({"type":"object"});
        Ok(json!({
            "generation":"1", "catalog_digest":"a".repeat(64), "composition_digest":self.digest,
            "tools":[{"name":"work","description":"Synthetic work","input_schema":schema,
                "schema_digest":cortexkit_role_tool_provider::catalog::schema_digest(&schema).unwrap(),
                "semantics":1,"capabilities":[]}],
        }))
    }

    async fn declare(
        &self,
        _: &str,
        _: &cortexkit_role_step_transform_provider::subscription::DeclareRequest,
    ) -> Result<Value, broca_fetch_plan::FetchError> {
        panic!("the fixture has no transform provider")
    }

    async fn describe_compaction(
        &self,
        _: &str,
    ) -> Result<broca_fetch_plan::DescribeAnswer, broca_fetch_plan::FetchError> {
        panic!("the fixture has no compaction provider")
    }
}

#[derive(Default)]
pub(super) struct Gate {
    used: AtomicBool,
    entered: Notify,
    release: Notify,
}

impl Gate {
    async fn pause(&self) {
        // Count a replay without making it wait on a gate already used by the original request.
        if self.used.swap(true, Ordering::SeqCst) {
            return;
        }
        self.entered.notify_one();
        self.release.notified().await;
    }

    pub async fn entered(&self) {
        broca_test_support::wait_for("backup cut", self.entered.notified(), String::new).await;
    }

    pub fn release(&self) {
        self.release.notify_one();
    }
}

pub(super) struct Executor(pub Arc<Script>);

struct Model<'a> {
    script: &'a Script,
    run: &'a str,
    queue_cut: bool,
    tool: bool,
    steps: AtomicUsize,
}

#[async_trait]
impl Provider for Model<'_> {
    async fn step(&self, _: StepId, options: &CallOptions) -> mpsc::Receiver<NormalizedEvent> {
        self.script
            .calls
            .lock()
            .unwrap()
            .model
            .push(self.run.into());
        let first = self.steps.fetch_add(1, Ordering::SeqCst) == 0;
        if first && self.queue_cut {
            self.script.queued.pause().await;
        }
        let call = first && self.tool;
        let (tx, rx) = mpsc::channel(3);
        let bytes = self.render_request(options);
        tx.try_send(NormalizedEvent::Control(ProviderControl::AttemptFinished {
            attempt: serde_json::from_value(json!({
                "attempt":0,"request_body_len":bytes.len(),
                "request_body_sha256":broca_core::render::request_digest_hex(&bytes),
                "http_status":200,"response_body_len":0,"response_body_sha256":"0".repeat(64),
                "outcome":"complete","ts_ms":super::START,"sent_at_ms":super::START,
            }))
            .unwrap(),
        }))
        .unwrap();
        let content = if call {
            ContentBlock::ToolCall(ToolCall {
                tool_call_id: ToolCallId("synthetic-provider-call".into()),
                tool_name: "work".into(),
                input: json!({}).into(),
                thought_signature: None,
                provider_state: None,
            })
        } else {
            ContentBlock::Text {
                text: "A synthetic answer.".into(),
            }
        };
        tx.try_send(NormalizedEvent::Control(
            ProviderControl::AssistantMessage {
                message: AssistantMessage {
                    message_id: MessageId(format!(
                        "model-message-{}",
                        self.steps.load(Ordering::SeqCst)
                    )),
                    content: vec![content],
                },
            },
        ))
        .unwrap();
        tx.try_send(NormalizedEvent::Control(ProviderControl::Finished {
            usage: Usage::default(),
            finish_reason: if call {
                FinishReason::ToolCalls
            } else {
                FinishReason::Stop
            },
            retries_used: 0,
        }))
        .unwrap();
        rx
    }
}

struct Tools<'a> {
    script: &'a Script,
    cut: bool,
}

impl Tools<'_> {
    async fn answer(&self, ctx: &BatchCtx, call: &ToolCall, key: &str) -> DispatchResult {
        self.script
            .calls
            .lock()
            .unwrap()
            .tool
            .push((ctx.run_id.0.clone(), key.into()));
        if self.cut {
            self.script.running.pause().await;
        }
        DispatchResult::Completed(
            ToolResult {
                tool_call_id: call.tool_call_id.clone(),
                output: ToolOutput::Text {
                    text: "The synthetic tool finished.".into(),
                },
                cut: None,
                provider_error_code: None,
                refused: false,
                is_error: false,
            }
            .into(),
        )
    }
}

#[async_trait]
impl ToolPlane for Tools<'_> {
    async fn batch_started(
        &self,
        _: &BatchCtx,
        _: &[ToolCall],
        _: &ToolManifest,
    ) -> Result<(), ToolPlaneError> {
        Ok(())
    }

    async fn batch_finished(&self, _: &BatchCtx) -> Result<(), ToolPlaneError> {
        Ok(())
    }

    async fn dispatch(&self, ctx: &BatchCtx, call: &ToolCall) -> DispatchResult {
        self.answer(ctx, call, &call.tool_call_id.0).await
    }

    async fn dispatch_keyed(
        &self,
        ctx: &BatchCtx,
        call: &ToolCall,
        key: broca_core::tool_plane::DispatchKey<'_>,
    ) -> DispatchResult {
        self.answer(ctx, call, key.call_key).await
    }
}

struct Cards<'a>(&'a Script);

#[async_trait]
impl broca_core::ApprovalPolicy for Cards<'_> {
    async fn decide(&self, call: &ToolCall) -> ApprovalResponse {
        self.0
            .calls
            .lock()
            .unwrap()
            .cards
            .push(call.tool_call_id.0.clone());
        ApprovalResponse::Allow {
            tool_call_id: call.tool_call_id.clone(),
        }
    }
}

#[async_trait]
impl BudgetOwner for Script {
    fn needs_check(&self, _: &AuthSelection) -> bool {
        true
    }

    fn rates(&self, _: &str, _: &str) -> Option<CostSchedule> {
        Some(CostSchedule {
            input: Some(1.0),
            output: Some(2.0),
            ..Default::default()
        })
    }

    async fn verdict(
        &self,
        bind: &BindIdentity,
        _: Option<&SessionScope>,
        request: VerdictRequest,
        question: Question,
        _: tokio::time::Instant,
    ) -> BudgetReply {
        let value = serde_json::to_value(request).unwrap();
        self.calls.lock().unwrap().spend.push(value.clone());
        let answer = if question == Question::Release {
            Verdict::allow()
        } else if bind.session == "spent"
            && !self.release_spend.load(Ordering::SeqCst)
            && value["hold_id"].is_string()
        {
            Verdict::Refuse {
                limit: SpendLimit::new(
                    Scope::Overall,
                    Period::Day,
                    20,
                    20,
                    super::START + 3_600_000,
                ),
            }
        } else {
            Verdict::allow_with_hold(
                value["hold_id"].as_str().map_or_else(
                    || {
                        format!(
                            "hold-{}",
                            value["request_id"].as_str().expect("budget request ID")
                        )
                    },
                    str::to_owned,
                ),
                super::START + 7_200_000,
            )
        };
        BudgetReply::answer(answer)
    }

    async fn release(&self, release: broca_session_loop::spend_limit::HoldRelease<'_>) -> bool {
        let run = release.run_id;
        let hold = release.hold_id.to_owned();
        self.calls
            .lock()
            .unwrap()
            .releases
            .push(format!("{run}:{hold}"));
        true
    }
}

struct Accounts<'a> {
    budget: Option<&'a RunBudget>,
    recheck: bool,
}

#[async_trait]
impl<'a> AccountContinue<Model<'a>> for Accounts<'_> {
    async fn ask(&self, _: &Wall<'_>) -> Answer<Model<'a>> {
        Answer::Stay(None)
    }

    fn adopted(&self, _: &AuthSelection) {}

    fn spend_budget(&self) -> Option<&RunBudget> {
        self.budget
    }

    fn recheck_spend_limit(&self) -> bool {
        self.recheck
    }
}

#[async_trait]
impl RunExecutor for Executor {
    fn spend_budget(&self) -> Option<Arc<dyn BudgetOwner>> {
        Some(self.0.clone())
    }

    async fn execute_on_store(
        &self,
        job: StoreRunJob,
        out: mpsc::Sender<OutputEvent>,
    ) -> StoreRunEnd {
        let StoreRunJob {
            mut req,
            mut control,
            mut writer,
            mut parts,
            mode,
            spend_budget,
            ..
        } = job;
        // The script chooses where to pause based on the sender's words. The real run loop
        // admits, sends, dispatches and finishes the turn.
        let input = serde_json::to_string(&req.input).unwrap();
        if input.contains("vault-waiter") && !self.0.vault_ready.load(Ordering::SeqCst) {
            return StoreRunEnd {
                parts,
                result: Err(StoreRunError::Admission(
                    broca_core::RunError::VaultReloadRefused(
                        "The scripted credential vault is reloading.".into(),
                    ),
                )),
            };
        }
        let run = req.run_id.0.clone();
        let model = Model {
            script: &self.0,
            run: &run,
            queue_cut: input.contains("queue-cut"),
            tool: input.contains("use-tool") || input.contains("tool-cut"),
            steps: AtomicUsize::new(0),
        };
        let auth: AuthSelection = serde_json::from_value(
            json!({"credential_id":"synthetic-fixture", "auth_method":"apikey"}),
        )
        .unwrap();
        control.auth_selection = Some(auth.clone());
        let clock = control.clock.clone();
        let now = || clock.as_ref().map_or(super::START, |clock| clock.now_ms());
        let accounts = Accounts {
            budget: spend_budget.as_deref(),
            recheck: mode == StoreRunMode::RecheckSpendLimit,
        };
        let seams = broca_session_loop::run::Seams {
            ordered: control.ordered_display.as_deref(),
            steer_yields: None,
            provider: &model,
            tools: &Tools {
                script: &self.0,
                cut: input.contains("tool-cut"),
            },
            bind: req.session.clone(),
            out: Some(&out),
            cancel: control.cancel.clone().unwrap_or_default(),
            stop: control.stop_requested.clone().unwrap_or_default(),
            held: None,
            approval: &Cards(&self.0),
            hook_plane: None,
            now_ms: &now,
            session_address: None,
            compaction_plane: None,
            compaction_session: None,
            compaction_changes: false,
            keep_warm: None,
            account_reports: None,
            max_same_account_wait: Default::default(),
            auth_selection: Some(auth),
            step_progress: control.step_progress.clone(),
            accepting_drain: control.accepting_drain.clone(),
            model_call_ready: None,
            shutdown_seal: control.shutdown_seal.clone(),
            pause_for_auth_at_start: None,
            account_continue: Some(&accounts),
        };
        let result = async {
            match mode {
                StoreRunMode::Fresh => {
                    let admission = broca_session_loop::admit::admission(
                        &mut req,
                        &control,
                        &model,
                        writer.operations(),
                        Some(now()),
                    )
                    .map_err(StoreRunError::Admission)?;
                    broca_session_loop::run::run(&mut writer, parts.as_mut(), admission, &seams)
                        .await
                }
                StoreRunMode::Seal(cause) => {
                    broca_session_loop::seal(&mut writer, parts.as_ref(), &seams, cause).await
                }
                _ => broca_session_loop::run::resume(&mut writer, parts.as_ref(), &seams).await,
            }
            .map_err(StoreRunError::Loop)
        }
        .await;
        StoreRunEnd { parts, result }
    }

    async fn fork_call(&self, job: ForkCallJob) -> ForkCallOutcome {
        self.0.calls.lock().unwrap().model.push(job.run_id);
        ForkCallOutcome::Answered {
            answer: "A synthetic side answer.".into(),
            finish: "end_turn".into(),
            usage: Default::default(),
        }
    }
}

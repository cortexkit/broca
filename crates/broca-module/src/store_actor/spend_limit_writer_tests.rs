use super::super::tests::request;
use super::super::*;
use super::*;
use broca_core::{Clock, OutputEvent, Provider};
use broca_protocol::spend_budget::{Period, Scope, SpendLimit, Verdict, VerdictRequest};
use broca_protocol::{NormalizedEvent, StepId};
use broca_session_loop::account_move::{AccountContinue, Answer, Move, Refusal, Wall};
use broca_session_loop::spend_limit::{BudgetOwner, BudgetReply, Question, RunBudget};
use broca_session_store::record::{SpendLimitPause, SpendLimitQuestion};
use std::collections::VecDeque;
use std::sync::atomic::{AtomicUsize, Ordering};

#[path = "spend_limit_writer_admission.rs"]
mod admission;
#[path = "spend_limit_writer_audit.rs"]
mod audit;
#[path = "spend_limit_writer_tests/declined.rs"]
mod declined;
#[path = "pause_handoff_tests.rs"]
mod pause_handoff;
#[path = "spend_limit_writer_tests/spend_check_exact.rs"]
mod spend_check_exact;
#[path = "spend_limit_writer_tests/spend_check_replay.rs"]
mod spend_check_replay;
#[path = "spend_limit_writer_tests/spending_unsettled.rs"]
mod spending_unsettled;
#[path = "spend_limit_writer_tests/terminal_close.rs"]
mod terminal_close;
#[path = "spend_limit_writer_tests/withdrawal.rs"]
mod withdrawal;

const START: u64 = 1_900_000_235_000;
const RESET: u64 = START + 65_000;

fn limit(spent: u64) -> SpendLimit {
    SpendLimit::new(Scope::Overall, Period::Day, 20, spent, RESET)
}

#[derive(Default)]
struct Budget {
    exact: Mutex<spend_check_exact::Tracker>,
    require_answer: std::sync::atomic::AtomicBool,
    unanswered: std::sync::atomic::AtomicBool,
    removed: std::sync::atomic::AtomicBool,
    plan_covered: std::sync::atomic::AtomicBool,
    replies: Mutex<VecDeque<BudgetReply>>,
    requests: Mutex<Vec<VerdictRequest>>,
    purposes: Mutex<Vec<Question>>,
    released: Mutex<Vec<(String, String)>>,
    release_dispatch: Mutex<Vec<broca_session_loop::spend_limit::ModelDispatch>>,
    release_answered: tokio::sync::Notify,
    release_refused: tokio::sync::Notify,
    release_lookups: Mutex<VecDeque<BudgetReply>>,
    hang_release_lookup: std::sync::atomic::AtomicBool,
    verdict_gate: Mutex<Option<Arc<tokio::sync::Notify>>>,
    release_failures: AtomicUsize,
    withdrawals: Mutex<Vec<SpendLimitPause>>,
    withdrawal_seen: tokio::sync::Notify,
    withdrawal_gate: Mutex<Option<oneshot::Receiver<()>>>,
}

#[async_trait::async_trait]
impl BudgetOwner for Budget {
    async fn observe_payer(
        &self,
        _: &broca_protocol::SessionScope,
        _: tokio::time::Instant,
    ) -> Option<broca_core::payer_observation::PayerObservation> {
        panic!("the ordinary spending fixture does not observe a payer")
    }

    fn writes_spend_checks(&self) -> bool {
        self.exact.lock().unwrap().enabled
    }
    async fn spend_check_owner(&self) -> Option<broca_session_loop::spend_limit::SpendCheckOwner> {
        self.exact.lock().unwrap().owner.clone()
    }
    async fn exact_step_verdict(
        &self,
        _: &broca_session_loop::spend_limit::SpendCheckOwner,
        params: Value,
        _: broca_session_loop::spend_limit::RecheckGuard<'_>,
        _: tokio::time::Instant,
        payer: Option<broca_session_loop::spend_limit::ExactPayer<'_>>,
    ) -> broca_session_loop::spend_limit::SpendCheckReply {
        assert!(payer.is_none(), "ordinary questions omit payer evidence");
        let (reply, cut, reply_gate) = {
            let mut exact = self.exact.lock().unwrap();
            let id = params["request_id"]
                .as_str()
                .expect("budget request id")
                .to_owned();
            exact.asked.push(params);
            let reply = exact.opened.get(&id).cloned().map_or_else(
                || exact.replies.pop_front().expect("scripted exact verdict"),
                |answer| broca_session_loop::spend_limit::SpendCheckReply::Answer(Box::new(answer)),
            );
            if exact.deduplicate_openings {
                if let broca_session_loop::spend_limit::SpendCheckReply::Answer(answer) = &reply {
                    exact.opened.insert(id, (**answer).clone());
                }
            }
            (reply, exact.cut.take(), exact.reply_gate.take())
        };
        if let Some(cut) = cut {
            cut.notify_one();
            std::future::pending::<()>().await;
        }
        if let Some((arrived, send_reply)) = reply_gate {
            arrived.send(()).unwrap();
            send_reply.await.unwrap();
        }
        reply
    }
    fn must_wait_for_verdict(&self) -> bool {
        self.require_answer.load(Ordering::SeqCst)
    }
    async fn removed(&self) -> bool {
        self.removed.load(Ordering::SeqCst)
    }
    fn needs_check(&self, selection: &broca_records::record::AuthSelection) -> bool {
        selection.auth_method.as_deref() == Some("apikey")
            && !self.plan_covered.load(Ordering::SeqCst)
    }
    fn rates(&self, _: &str, _: &str) -> Option<broca_provider::spec::CostSchedule> {
        let exact = self.exact.lock().unwrap();
        if exact.unpriced {
            return None;
        }
        let price = exact.price.max(1.0);
        Some(broca_provider::spec::CostSchedule {
            input: Some(price),
            output: Some(2.0 * price),
            ..Default::default()
        })
    }
    async fn verdict(
        &self,
        _: &BindIdentity,
        _: Option<&broca_protocol::SessionScope>,
        request: VerdictRequest,
        question: Question,
        _: tokio::time::Instant,
    ) -> BudgetReply {
        self.requests.lock().unwrap().push(request);
        self.purposes.lock().unwrap().push(question);
        if question == Question::Release {
            if self.hang_release_lookup.swap(false, Ordering::SeqCst) {
                return std::future::pending().await;
            }
            return self
                .release_lookups
                .lock()
                .unwrap()
                .pop_front()
                .unwrap_or_else(|| BudgetReply::answer(Verdict::allow()));
        }
        if self.unanswered.swap(false, Ordering::SeqCst) {
            return BudgetReply::Unavailable;
        }
        let gate = self.verdict_gate.lock().unwrap().take();
        if let Some(gate) = gate {
            gate.notified().await;
        }
        self.replies
            .lock()
            .unwrap()
            .pop_front()
            .expect("scripted verdict")
    }
    async fn release(&self, release: broca_session_loop::spend_limit::HoldRelease<'_>) -> bool {
        let run_id = release.run_id;
        let hold_id = release.hold_id.to_owned();
        self.release_dispatch.lock().unwrap().push(release.dispatch);
        if self
            .release_failures
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1))
            .is_err()
        {
            self.released.lock().unwrap().push((run_id.into(), hold_id));
            self.release_answered.notify_one();
            return true;
        }
        self.release_refused.notify_one();
        false
    }
}

#[derive(Clone, Copy)]
enum Lane {
    Api,
    SpendCheck,
    Subscription,
    Admission,
    Continuation,
    Tool,
    AuthRequired,
    AccountLimit,
    Restart,
    ToolHeld,
}

impl Lane {
    fn metered_fixture(self) -> bool {
        matches!(
            self,
            Self::Api | Self::Continuation | Self::Tool | Self::Admission | Self::SpendCheck
        )
    }
}

struct Executor {
    spending_cards: Mutex<Option<Arc<crate::spend_card::delivery::Controller>>>,
    terminal_script: Mutex<Option<terminal_close::Script>>,
    dispatched_jobs: AtomicUsize,
    cancel_on_entry: std::sync::atomic::AtomicBool,
    /// Something refused the input of every new run before the run was started.
    input_refused: std::sync::atomic::AtomicBool,
    first_tool_after_admission: std::sync::atomic::AtomicBool,
    /// Refuses the next run before its start, after routing gave it this hold.
    refused_with_hold: Mutex<Option<String>>,
    fail_cancellation: std::sync::atomic::AtomicBool,
    pause_return: Mutex<Option<(oneshot::Sender<()>, oneshot::Receiver<()>)>>,
    budget: Arc<Budget>,
    lane: Lane,
    /// What routing admitted the runs under.
    admission_id: String,
    requests: Arc<Mutex<Vec<Vec<u8>>>>,
    rechecks: AtomicUsize,
    routing_repeats: Mutex<VecDeque<crate::executor::AdmissionRepeat>>,
    routing_questions: Mutex<Vec<Value>>,
    routing_granted: std::sync::atomic::AtomicBool,
    /// Routing keeps refusing the continuation at its spending limit on every check.
    hold_continuation: std::sync::atomic::AtomicBool,
    decline_continuation: std::sync::atomic::AtomicBool,
    decline_admission: Mutex<Option<StoreRunMode>>,
    /// Asked for another account, routing says on every check that the run's model list is
    /// withdrawn.
    list_withdrawn: std::sync::atomic::AtomicBool,
    recheck_waited: Mutex<Option<bool>>,
    walls: Mutex<Vec<(u64, u64, Option<u64>)>>,
    /// The step's refusals that each of those questions named.
    refusals: Mutex<Vec<Vec<Refusal>>>,
    held: Arc<crate::held_slots::HeldSlots>,
    held_cleanup: Mutex<Option<Arc<dyn broca_core::tool_plane::ProviderHeldLifecycle>>>,
}

struct Model {
    requests: Arc<Mutex<Vec<Vec<u8>>>>,
    quota_wall: bool,
    first_tool: bool,
}

#[async_trait::async_trait]
impl Provider for Model {
    async fn step(
        &self,
        step: StepId,
        opts: &broca_protocol::request::CallOptions,
    ) -> mpsc::Receiver<NormalizedEvent> {
        use broca_protocol::provider::{AccountLimitDisposition, ProviderControl};
        let body = self.render_request(opts);
        let bytes = body.len();
        let sha = broca_core::render::request_digest_hex(&body);
        self.requests.lock().unwrap().push(body);
        let events = if self.quota_wall {
            let mut attempt: broca_protocol::ModelAttempt = serde_json::from_value(json!({
                "attempt": 0, "request_body_len": bytes, "request_body_sha256": sha, "response_body_len": 0,
                "response_body_sha256": "0".repeat(64), "outcome": "http_error", "ts_ms": START + 3,
                "served_account_ref": "first-sign-in"
            })).unwrap();
            attempt.account_observation.limit = Some(broca_protocol::AttemptAccountLimit {
                disposition: AccountLimitDisposition::ACCOUNT,
                observed_at_ms: START + 2,
                resets_at_ms: Some(RESET),
                resets_at_source: Some("body".into()),
                limit_window: Some("seven_day".into()),
            });
            vec![
                NormalizedEvent::Control(ProviderControl::AttemptFinished { attempt }),
                NormalizedEvent::Control(ProviderControl::Error {
                    error: serde_json::from_value(json!({
                        "class": "transient", "message": "quota reached", "status": 429,
                        "provider_code": "account_limit_exhausted", "limit_window": "seven_day",
                        "resets_at_ms": RESET, "retry_after_secs": 5.0
                    }))
                    .unwrap(),
                    retries_used: 0,
                }),
            ]
        } else if self.first_tool && step == StepId(1) {
            super::super::tests::read_step("example-call")
        } else {
            text_step("example-answer", "The run continued.")
        };
        let (tx, rx) = mpsc::channel(16);
        for event in events {
            tx.try_send(event).unwrap();
        }
        rx
    }
}

fn selection(
    lane: Lane,
    account: &str,
    admission_id: &str,
) -> broca_records::record::AuthSelection {
    serde_json::from_value(json!({
        "credential_id": format!("credential-{account}"), "account_ref": account,
        "auth_method": if lane.metered_fixture() { "apikey" } else { "oauth" },
        "account_decision": {"path":"routed", "admission_id": admission_id,
            "decision_id": format!("decision-{account}"), "conversation_key": "example-conversation"}
    })).unwrap()
}

impl Executor {
    fn selection(&self, account: &str) -> broca_records::record::AuthSelection {
        selection(self.lane, account, &self.admission_id)
    }
}

fn list_withdrawn() -> broca_protocol::ProviderError {
    serde_json::from_value(json!({
        "class": "permanent", "provider_code": "catalog_withdrawn",
        "message": "the model list is withdrawn"
    }))
    .unwrap()
}

struct Accounts<'a> {
    executor: &'a Executor,
    budget: &'a RunBudget,
    recheck: bool,
    admission_pause: Option<SpendLimitPause>,
    payer_fence: Option<broca_session_loop::payer_fence::PayerFence>,
    declined: Option<broca_protocol::SpendDeclined>,
}

#[async_trait::async_trait]
impl AccountContinue<Model> for Accounts<'_> {
    async fn ask(&self, wall: &Wall<'_>) -> Answer<Model> {
        self.executor.walls.lock().unwrap().push((
            wall.attempt_seq,
            wall.observed_at_ms,
            wall.retry_after_s,
        ));
        let refusals = wall.refusals.to_vec();
        self.executor.refusals.lock().unwrap().push(refusals);
        if self.recheck && self.executor.list_withdrawn.load(Ordering::SeqCst) {
            Answer::End(Box::new(list_withdrawn()))
        } else if self.recheck
            && self
                .executor
                .decline_continuation
                .swap(false, Ordering::SeqCst)
        {
            Answer::Hold(broca_protocol::error::AccountContinueAnswer {
                routing_code: "spend_limit_reached".into(),
                until_ms: Some(RESET),
                reason: None,
                spend_limit: Some(Box::new(declined::detail())),
            })
        } else if self.recheck && !self.executor.hold_continuation.load(Ordering::SeqCst) {
            Answer::Move(Box::new(Move {
                selection: self.executor.selection("next-sign-in"),
                account: "next-sign-in".into(),
                valid_until_ms: RESET + 600_000,
                render: None,
                context_limit: None,
                provider: Model {
                    first_tool: false,
                    requests: self.executor.requests.clone(),
                    quota_wall: false,
                },
            }))
        } else if matches!(self.executor.lane, Lane::AccountLimit) {
            Answer::Stay(Some(broca_protocol::error::AccountContinueAnswer {
                routing_code: "no_route".into(),
                until_ms: Some(RESET),
                reason: Some("concurrency_full".into()),
                spend_limit: None,
            }))
        } else {
            Answer::Hold(broca_protocol::error::AccountContinueAnswer {
                routing_code: "spend_limit_reached".into(),
                until_ms: Some(RESET),
                reason: None,
                spend_limit: Some(Box::new(SpendLimitReached::new(limit(21)))),
            })
        }
    }
    fn adopted(&self, _: &broca_records::record::AuthSelection) {}
    fn spend_budget(&self) -> Option<&RunBudget> {
        Some(self.budget)
    }
    fn spend_at_admission(&self) -> Option<&SpendLimitPause> {
        self.admission_pause.as_ref()
    }
    fn spend_declined_at_admission(&self) -> Option<&broca_protocol::SpendDeclined> {
        self.declined.as_ref()
    }
    fn recheck_spend_limit(&self) -> bool {
        self.recheck
    }
    fn payer_fence(&self) -> Option<&broca_session_loop::payer_fence::PayerFence> {
        self.payer_fence.as_ref()
    }
}

#[async_trait::async_trait]
impl RunExecutor for Executor {
    fn provider_held_lifecycle(
        &self,
    ) -> Option<Arc<dyn broca_core::tool_plane::ProviderHeldLifecycle>> {
        self.held_cleanup.lock().unwrap().clone()
    }

    fn spending_cards(&self) -> Option<Arc<crate::spend_card::delivery::Controller>> {
        self.spending_cards.lock().unwrap().clone()
    }

    fn spend_budget(&self) -> Option<Arc<dyn BudgetOwner>> {
        Some(self.budget.clone())
    }

    async fn repeat_waiting_admission(
        &self,
        _session: &BindIdentity,
        question: &crate::executor::WaitingAdmission,
        _stop: &CancellationToken,
    ) -> crate::executor::AdmissionRepeat {
        use crate::executor::AdmissionRepeat;
        self.routing_questions
            .lock()
            .unwrap()
            .push(question.saved.params_json());
        let reply = self
            .routing_repeats
            .lock()
            .unwrap()
            .pop_front()
            .expect("scripted Routing reply");
        if matches!(reply, AdmissionRepeat::Granted) {
            self.routing_granted.store(true, Ordering::SeqCst);
        }
        reply
    }

    async fn withdraw_spend_limit(&self, pause: &SpendLimitPause) {
        self.budget.withdrawals.lock().unwrap().push(pause.clone());
        self.budget.withdrawal_seen.notify_one();
        let gate = self.budget.withdrawal_gate.lock().unwrap().take();
        if let Some(gate) = gate {
            let _ = gate.await;
        }
    }

    async fn execute_on_store(
        &self,
        job: StoreRunJob,
        out: mpsc::Sender<OutputEvent>,
    ) -> StoreRunEnd {
        self.dispatched_jobs.fetch_add(1, Ordering::SeqCst);
        let StoreRunJob {
            mut req,
            mut control,
            mut writer,
            mut parts,
            mode,
            spend_budget,
            ..
        } = job;
        let script = self.terminal_script.lock().unwrap().take();
        if let Some(script) = script {
            return script.run(mode, writer, parts).await;
        }
        let fresh = mode == StoreRunMode::Fresh;
        let initial = fresh && req.run_id.0 == RUN;
        if fresh && self.cancel_on_entry.swap(false, Ordering::SeqCst) {
            control.cancel.as_ref().unwrap().cancel();
        }
        if fresh && self.input_refused.load(Ordering::SeqCst) {
            control.pre_model_error = Some(crate::actor::pre_user::refusal_error());
        }
        if mode == StoreRunMode::Resume && self.fail_cancellation.swap(false, Ordering::SeqCst) {
            assert!(control.cancel.as_ref().unwrap().is_cancelled());
            return StoreRunEnd {
                parts,
                result: Err(StoreRunError::Loop(broca_session_loop::LoopError::Parts(
                    "injected error while ending a paused run".into(),
                ))),
            };
        }
        let recheck = mode == StoreRunMode::RecheckSpendLimit;
        let checks = if recheck {
            self.rechecks.fetch_add(1, Ordering::SeqCst) + 1
        } else {
            0
        };
        let budget = spend_budget.unwrap();
        let repeated_decline = if recheck && matches!(self.lane, Lane::Admission) {
            let asked = self.routing_questions.lock().unwrap().last().cloned();
            match (writer.newest_pause(&req.run_id.0).await.unwrap(), asked) {
                (Some((seq, pause)), Some(asked)) if pause.routing_admission.is_some() => {
                    budget.take_routing_decline(seq, &asked).and_then(|reply| {
                        let error: Value = serde_json::from_slice(&reply).unwrap();
                        let detail = serde_json::from_value(error["detail"].clone()).unwrap();
                        broca_protocol::SpendDeclined::from_answer(&detail)
                    })
                }
                _ => None,
            }
        } else {
            None
        };
        let declined = repeated_decline.or_else(|| {
            self.decline_admission
                .lock()
                .unwrap()
                .take_if(|wanted| *wanted == mode)
                .and_then(|_| broca_protocol::SpendDeclined::from_answer(&declined::detail()))
        });
        let waiting_at_admission = declined.is_none()
            && matches!(self.lane, Lane::Admission)
            && (fresh || (checks == 1 && !self.routing_granted.load(Ordering::SeqCst)));
        let auth =
            (!waiting_at_admission && declined.is_none()).then(|| self.selection("first-sign-in"));
        control.auth_selection = auth.clone();
        if let Some(hold) = self.refused_with_hold.lock().unwrap().take() {
            budget.learn_hold(hold);
            let error = broca_core::RunError::CredentialsUnavailable;
            return StoreRunEnd {
                parts,
                result: Err(StoreRunError::Admission(error)),
            };
        }
        let accounts = Accounts {
            executor: self,
            budget: &budget,
            recheck,
            payer_fence: writer.payer_fence().cloned(),
            declined,
            admission_pause: waiting_at_admission.then(|| SpendLimitPause {
                detail: SpendLimitReached::new(limit(21 + checks as u64))
                    .with_causes(serde_json::json!([{"code":"private-cause"}])),
                request_id: req.run_id.0.clone(),
                question: SpendLimitQuestion::RoutingAdmission,
            }),
        };
        let provider = Model {
            requests: self.requests.clone(),
            quota_wall: (fresh && matches!(self.lane, Lane::Continuation))
                || (initial && matches!(self.lane, Lane::AccountLimit)),
            first_tool: matches!(self.lane, Lane::Tool)
                || (initial && matches!(self.lane, Lane::ToolHeld))
                || self.first_tool_after_admission.load(Ordering::SeqCst),
        };
        let tools = pause_handoff::Tools::new(matches!(self.lane, Lane::ToolHeld));
        let (stop, drain) = self
            .budget
            .exact
            .lock()
            .unwrap()
            .restart_signals
            .take()
            .unwrap_or_default();
        if initial && matches!(self.lane, Lane::Restart) {
            stop.cancel();
        }
        let now = || control.clock.as_ref().unwrap().now_ms();
        let seams = broca_session_loop::Seams {
            ordered: None,
            provider: &provider,
            tools: &tools,
            bind: req.session.clone(),
            out: Some(&out),
            cancel: control.cancel.clone().unwrap_or_default(),
            stop,
            held: if matches!(self.lane, Lane::ToolHeld) {
                Some(self.held.as_ref())
            } else {
                None
            },
            approval: &broca_core::AllowAll,
            hook_plane: None,
            now_ms: &now,
            session_address: None,
            compaction_plane: None,
            compaction_session: None,
            compaction_changes: false,
            keep_warm: None,
            account_reports: None,
            max_same_account_wait: Default::default(),
            accepting_drain: drain,
            auth_selection: auth,
            step_progress: None,
            model_call_ready: None,
            shutdown_seal: None,
            pause_for_auth_at_start: (initial && matches!(self.lane, Lane::AuthRequired)).then(|| {
                serde_json::from_value(json!({
                    "class": "auth_required", "provider_code": "needs_reauth", "message": "vault needs sign-in"
                }))
                .unwrap()
            }),
            account_continue: Some(&accounts),
            steer_yields: None,
        };
        let result = if fresh {
            match broca_session_loop::admit::admission(
                &mut req,
                &control,
                &provider,
                writer.operations(),
                Some(now()),
            ) {
                Ok(admission) => {
                    broca_session_loop::run(&mut writer, parts.as_mut(), admission, &seams)
                        .await
                        .map_err(StoreRunError::Loop)
                }
                Err(error) => Err(StoreRunError::Admission(error)),
            }
        } else if let StoreRunMode::Seal(cause) = mode {
            broca_session_loop::seal(&mut writer, parts.as_ref(), &seams, cause)
                .await
                .map_err(StoreRunError::Loop)
        } else {
            broca_session_loop::resume(&mut writer, parts.as_ref(), &seams)
                .await
                .map_err(StoreRunError::Loop)
        };
        if recheck {
            *self.recheck_waited.lock().unwrap() = Some(
                result
                    .as_ref()
                    .is_ok_and(|finished| finished.paused == Some(PauseReason::SpendLimit)),
            );
        }
        if result.as_ref().is_ok_and(|done| done.paused.is_some()) {
            let gate = self.pause_return.lock().unwrap().take();
            if let Some((ready, release)) = gate {
                ready.send(()).unwrap();
                release.await.unwrap();
                if recheck {
                    // Fail the job while leaving the durable pause and the writer intact.
                    return StoreRunEnd {
                        parts,
                        result: Err(StoreRunError::Loop(broca_session_loop::LoopError::Parts(
                            "injected recheck read error".into(),
                        ))),
                    };
                }
            }
        }
        StoreRunEnd { parts, result }
    }
}

struct Fixture {
    actor: StoreActor<&'static MemoryBackend>,
    executor: Arc<Executor>,
    parts: SharedParts,
    bus: Arc<Bus>,
    root: std::path::PathBuf,
    clock: Clock,
    backend: &'static MemoryBackend,
    deployment: broca_session_store::keys::DeploymentKey,
}

impl Fixture {
    async fn new(name: &str, lane: Lane, replies: Vec<BudgetReply>) -> Self {
        Self::admitted_under(RUN, name, lane, replies).await
    }

    async fn admitted_under(
        admission_id: &str,
        name: &str,
        lane: Lane,
        replies: Vec<BudgetReply>,
    ) -> Self {
        Self::with_deployment(admission_id, name, lane, replies, deployment()).await
    }

    async fn with_deployment(
        admission_id: &str,
        name: &str,
        lane: Lane,
        replies: Vec<BudgetReply>,
        deployment: broca_session_store::keys::DeploymentKey,
    ) -> Self {
        let root = broca_test_support::scratch_root()
            .join(format!("spend-limit-{name}-{}", std::process::id()));
        std::fs::create_dir_all(&root).unwrap();
        std::fs::write(
            root.join("test-clock"),
            json!({"now_ms": START}).to_string(),
        )
        .unwrap();
        let clock = Clock::for_state_root(&root).unwrap();
        let backend: &'static MemoryBackend = Box::leak(Box::default());
        let mut session = Session::create(
            backend,
            SessionAddr(ADDR.into()),
            triple(),
            &deployment,
            false,
        )
        .await
        .unwrap();
        let parts = SharedParts::new(Box::new(MemoryParts::default()));
        let bus = Arc::new(Bus::default());
        crate::store_run_events::observe(&mut session, &bind(), bus.clone());
        let executor = Arc::new(Executor {
            spending_cards: Default::default(),
            terminal_script: Default::default(),
            dispatched_jobs: Default::default(),
            cancel_on_entry: Default::default(),
            input_refused: Default::default(),
            first_tool_after_admission: Default::default(),
            refused_with_hold: Default::default(),
            fail_cancellation: Default::default(),
            pause_return: Mutex::new(None),
            budget: Arc::new(Budget {
                replies: Mutex::new(replies.into()),
                require_answer: matches!(lane, Lane::SpendCheck).into(),
                unanswered: matches!(lane, Lane::SpendCheck).into(),
                ..Budget::default()
            }),
            lane,
            admission_id: admission_id.into(),
            requests: Default::default(),
            rechecks: AtomicUsize::new(0),
            routing_repeats: Default::default(),
            routing_questions: Default::default(),
            routing_granted: Default::default(),
            hold_continuation: Default::default(),
            decline_continuation: Default::default(),
            decline_admission: Default::default(),
            list_withdrawn: Default::default(),
            recheck_waited: Mutex::new(None),
            walls: Default::default(),
            refusals: Default::default(),
            held: crate::held_slots::HeldSlots::new(),
            held_cleanup: Default::default(),
        });
        let actor = StoreActor::new(bind(), session, executor.clone(), Box::new(parts.clone()))
            .with_retention_clock(clock.clone());
        Self {
            actor,
            executor,
            parts,
            bus,
            root,
            clock,
            backend,
            deployment,
        }
    }

    async fn start(&mut self) {
        let result = self.begin(RUN, broca_protocol::Delivery::Queue).await;
        self.actor.run_current_to_end().await;
        assert!(matches!(result.await.unwrap(), SendOutcome::Active { .. }));
    }

    async fn begin(
        &mut self,
        id: &str,
        delivery: broca_protocol::Delivery,
    ) -> oneshot::Receiver<SendOutcome> {
        self.begin_request(
            id,
            delivery,
            request("Continue when the limit clears."),
            None,
        )
        .await
    }

    async fn begin_request(
        &mut self,
        id: &str,
        delivery: broca_protocol::Delivery,
        request: SubmissionRequest,
        plan: Option<Box<crate::session_cmd::SendPlan>>,
    ) -> oneshot::Receiver<SendOutcome> {
        let (reply, result) = oneshot::channel();
        self.actor
            .handle(LineageCmd::Send {
                send: crate::session_cmd::ActorSend {
                    opening_agent_id: None,
                    list_wait: Default::default(),
                    session_class: None,
                    retention: None,
                    stop_sequences_named: false,
                    conversation_key: None,
                    title: None,
                    run_id: Some(RunId(id.into())),
                    request: Box::new(request),
                    kind: RunKind::FreshOrResume,
                    key: crate::session_cmd::SendKey::RunId,
                    skip_materialization: false,
                    delivery,
                    plan,
                    order: None,
                },
                reply,
            })
            .await;
        result
    }

    fn set_time(&self, now: u64) {
        std::fs::write(
            self.root.join("test-clock"),
            json!({"now_ms": now}).to_string(),
        )
        .unwrap();
        self.clock.refresh().unwrap();
    }

    async fn tick(&mut self, now: u64) {
        self.set_time(now);
        self.wake().await;
    }

    /// Waits for what reads the session's records in the background, so that a test counts only
    /// what its own check reads. A run that starts has the image index built from them on a
    /// thread of its own, and one that is refused at the spending limit ends without it. Opening
    /// a session has its live display read them, too.
    async fn finish_background_reads(&mut self) {
        if let Some(build) = self.actor.media_build.take() {
            self.actor.media_built(build.await).await;
        }
        if let Some(fanout) = &self.actor.fanout {
            fanout.finish_seeding().await;
        }
    }

    async fn wake(&mut self) {
        self.actor.wake_spend_limit().await;
        if self.actor.run.is_some() {
            self.actor.run_current_to_end().await;
        }
    }

    async fn reopen(self) -> Self {
        self.reopen_with(None).await
    }

    async fn reopen_with(self, seed: Option<Record>) -> Self {
        drop(self.actor);
        let mut session = Session::load(
            self.backend,
            SessionAddr(ADDR.into()),
            &triple(),
            &self.deployment,
        )
        .await
        .unwrap();
        if let Some(record) = seed {
            session.append(&[record], true).await.unwrap();
        }
        crate::store_run_events::observe(&mut session, &bind(), self.bus.clone());
        let mut actor = StoreActor::new(
            bind(),
            session,
            self.executor.clone(),
            Box::new(self.parts.clone()),
        )
        .with_retention_clock(self.clock.clone())
        .with_readers(Arc::new(move || self.backend));
        actor.recover().await;
        Self { actor, ..self }
    }

    fn count_sends(&self) -> usize {
        self.executor.requests.lock().unwrap().len()
    }

    async fn sample(&self, name: &str) -> Served {
        let value = served(&self.actor.session, &self.parts, &self.bus).await;
        if let Some(dir) = std::env::var_os("BROCA_SPEND_LIMIT_WRITER_SAMPLE_DIR") {
            write_sample(&std::path::PathBuf::from(dir), name, &value);
        }
        value
    }

    async fn head_sample(&mut self, name: &str) -> Value {
        use crate::store_reads::{StoreReadOutcome, StoreReadReply, StoreReadRequest};
        let StoreReadOutcome::Served(reply) = self.actor.store_read(&StoreReadRequest::Head).await
        else {
            panic!("the actor must answer its head")
        };
        let StoreReadReply::Head(Ok(head)) = *reply else {
            panic!("expected a session head")
        };
        let value = serde_json::to_value(head.reply).unwrap();
        save_sample(&format!("{name}.head"), &value);
        value
    }
}

/// Writes an answer to a file for the programs that read it, when a folder is named for them.
fn save_sample(name: &str, value: &Value) {
    if let Some(dir) = std::env::var_os("BROCA_SPEND_LIMIT_WRITER_SAMPLE_DIR") {
        let dir = std::path::PathBuf::from(dir);
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join(format!("{name}.json")), format!("{value:#}\n")).unwrap();
    }
}

#[path = "spend_limit_writer_tests/cancelled_tool_turns.rs"]
mod cancelled_tool_turns;
#[path = "spend_limit_writer_tests/harness_freeze.rs"]
mod harness_freeze;
#[path = "spend_limit_writer_tests/refused_starts.rs"]
mod refused_starts;
#[path = "spend_limit_writer_tests/stop_all.rs"]
mod stop_all;
#[path = "spend_limit_writer_tests/waiting_messages.rs"]
mod waiting_messages;

#[tokio::test]
async fn spend_check_away_writes_a_wait_without_dispatch_or_approval() {
    let mut f = Fixture::new("unanswered", Lane::SpendCheck, vec![]).await;
    f.start().await;
    assert_eq!(f.count_sends(), 0);
    assert_eq!(
        f.actor.unfinished_run().unwrap().paused,
        Some(PauseReason::SpendCheck)
    );
    let head = f.head_sample("wait-for-owner").await;
    assert_eq!(head["last_run_state"]["reason"], "spend_check");
    assert!(head.get("last_run_spend_limit").is_none());
    let mut f = f.reopen().await;
    assert_eq!(
        f.actor.unfinished_run().unwrap().paused,
        Some(PauseReason::SpendCheck)
    );
    assert_eq!(f.count_sends(), 0);
    assert_eq!(
        f.head_sample("still-waiting").await["last_run_state"],
        head["last_run_state"]
    );
}

#[tokio::test]
async fn spend_check_retries_the_missing_lookup_on_the_actor_clock() {
    let mut f = Fixture::new(
        "check-after-outage",
        Lane::SpendCheck,
        vec![
            BudgetReply::Unavailable,
            BudgetReply::answer(Verdict::allow()),
        ],
    )
    .await;
    f.start().await;
    let run = f.actor.unfinished_run().unwrap();
    assert_eq!(run.paused, Some(PauseReason::SpendCheck));
    let original = f.actor.session.newest_pause(RUN).await.unwrap().unwrap();
    assert_eq!(f.executor.budget.requests.lock().unwrap().len(), 1);
    assert_eq!(f.count_sends(), 0);
    assert_eq!(f.actor.spend_deadline(), Some(START + 1_000));
    f.tick(START + 999).await;
    assert_eq!(f.executor.rechecks.load(Ordering::SeqCst), 0);
    f.tick(START + 1_000).await;
    assert_eq!(f.executor.rechecks.load(Ordering::SeqCst), 1);
    assert_eq!(f.count_sends(), 0);
    assert_eq!(
        f.actor.session.newest_pause(RUN).await.unwrap().unwrap(),
        original
    );
    assert_eq!(f.actor.spend_deadline(), Some(START + 3_000));
    let mut f = f.reopen().await;
    assert_eq!(
        f.actor.session.newest_pause(RUN).await.unwrap().unwrap(),
        original
    );
    assert_eq!(f.count_sends(), 0);
    let ready = f.actor.spend_deadline().expect("no wake after reopen");
    assert_eq!(ready, START + 3_000);
    assert_eq!(f.executor.budget.requests.lock().unwrap().len(), 2);
    f.tick(ready).await;
    assert_eq!(f.count_sends(), 1);
    assert!(f.actor.unfinished_run().is_none());
    assert_eq!(f.actor.spend_deadline(), None);
    // The completed turn received no hold ID. Its last lookup is cleanup,
    // not another request for permission to send.
    let budget = &f.executor.budget;
    let asked = budget.requests.lock().unwrap();
    let purposes = budget.purposes.lock().unwrap();
    assert!(matches!(
        purposes.as_slice(),
        [
            Question::Dispatch,
            Question::Paused,
            Question::Paused,
            Question::Release
        ]
    ));
    let (release, asked) = asked.split_last().unwrap();
    assert_eq!(asked.len(), 3);
    assert_eq!(release.request_id, RUN);
    assert_eq!(release.est_cost_nanos, 0);
    assert!(release.hold_id.is_none());
    assert_eq!(asked[0].request_id, RUN);
    assert_eq!(asked[0].est_cost_nanos, 0);
    for again in &asked[1..] {
        assert_eq!(
            serde_json::to_value(again).unwrap(),
            serde_json::to_value(&asked[0]).unwrap()
        );
    }
}

#[tokio::test]
async fn spend_check_expires_at_its_original_deadline_after_reopen() {
    for late in [0, 90_000] {
        let mut f = Fixture::new("expired-check", Lane::SpendCheck, vec![]).await;
        f.start().await;
        f.set_time(START + 59_999);
        let mut f = f.reopen().await;
        assert_eq!(f.actor.spend_deadline(), Some(START + 60_000));
        f.tick(START + 60_000 + late).await;
        assert_eq!(f.executor.rechecks.load(Ordering::SeqCst), 0);
        assert_eq!(f.count_sends(), 0);
        assert_eq!(f.actor.spend_deadline(), None);
        assert!(f.actor.unfinished_run().is_none());
        let mut f = f.reopen().await;
        f.tick(START + 180_000).await;
        assert_eq!(f.count_sends(), 0);
        let records = f.actor.session.open_log_records().await.unwrap();
        let ends: Vec<_> = records
            .iter()
            .filter_map(|(_, record)| match record {
                Record::RunEnd(end) => Some(end),
                _ => None,
            })
            .collect();
        assert_eq!(ends.len(), 1);
        assert_eq!(ends[0].reason, broca_protocol::RunFinishReason::Error);
        let error = ends[0].error.as_ref().unwrap().parse();
        assert_eq!(error["class"], "transient");
        assert_eq!(error["provider_code"], "spend_check_unavailable");
        assert!(error.get("cause").is_none());
    }
}

#[tokio::test]
async fn spend_limit_head_reports_the_reservation_but_the_rollback_record_keeps_only_the_total() {
    let limit = SpendLimit::new(
        Scope::Overall,
        Period::Day,
        5_000_000_000,
        3_160_344_000,
        RESET,
    )
    .with_held_nanos(2_993_944_000);
    let mut fixture = Fixture::new(
        "reserved-amount",
        Lane::Api,
        vec![
            BudgetReply::answer(Verdict::allow_with_hold("example-hold", RESET + 600_000)),
            BudgetReply::answer(Verdict::Refuse {
                limit: limit.clone(),
            }),
        ],
    )
    .await;
    fixture.start().await;
    assert_eq!(fixture.count_sends(), 0);
    let head = fixture.head_sample("reserved").await;
    assert_eq!(head["last_run_state"]["reason"], "spend_limit");
    assert_eq!(
        head["last_run_spend_limit"]["limit"],
        serde_json::to_value(&limit).unwrap()
    );
    let view = Session::view(
        fixture.backend,
        SessionAddr(ADDR.into()),
        &triple(),
        &deployment(),
    )
    .await
    .unwrap();
    let closed = crate::store_head::build(&view, &fixture.parts, false)
        .await
        .unwrap();
    let stored = closed.reply.last_run_spend_limit.unwrap().limit;
    assert_eq!(stored.spent_nanos, limit.spent_nanos);
    assert_eq!(stored.held_nanos, None);
}

#[tokio::test]
async fn spend_limit_writer_rechecks_on_interval_and_reset_without_changing_request_bytes() {
    let mut baseline = Fixture::new(
        "no-pause",
        Lane::Api,
        vec![BudgetReply::answer(Verdict::allow())],
    )
    .await;
    baseline.start().await;

    let vectors: Value = serde_json::from_str(
        cortexkit_role_llm_runner::vectors::file("head-last-run-spend-limit.json").unwrap(),
    )
    .unwrap();
    let expected = &vectors["answers"][0]["answer"];
    let first_detail: SpendLimitReached =
        serde_json::from_value(expected["last_run_spend_limit"].clone()).unwrap();
    assert_eq!(first_detail.limit.resets_at_ms, RESET);
    let mut changed_limit = first_detail.limit.clone();
    changed_limit.spent_nanos += 3;
    let mut fixture = Fixture::new(
        "pending-card",
        Lane::Api,
        vec![
            BudgetReply::answer(Verdict::allow_with_hold("example-hold", RESET + 600_000)),
            BudgetReply::answer(Verdict::Pending {
                limit: first_detail.limit.clone(),
                card_id: first_detail.card_id.clone().unwrap(),
            }),
            BudgetReply::answer(Verdict::Refuse {
                limit: changed_limit.clone(),
            }),
            BudgetReply::answer(Verdict::allow_with_hold("example-hold", RESET + 600_000)),
        ],
    )
    .await;
    fixture.start().await;
    assert_eq!(fixture.count_sends(), 0);
    assert_eq!(fixture.actor.spend_deadline(), Some(START + 60_000));
    let first = fixture.sample("with-card").await;
    assert_eq!(first.status["spend_limit"]["card_id"], "example-card");
    let head = fixture.head_sample("with-card").await;
    assert_eq!(
        head["last_run_state"]["state"],
        expected["last_run_state"]["state"]
    );
    assert_eq!(
        head["last_run_state"]["reason"],
        expected["last_run_state"]["reason"]
    );
    assert_eq!(
        broca_protocol::canonical_json_bytes(&head["last_run_spend_limit"]),
        broca_protocol::canonical_json_bytes(&expected["last_run_spend_limit"])
    );
    assert!(head["last_run_state"].get("last_run_spend_limit").is_none());
    let meta: cortexkit_role_llm_runner::read::HeadMeta = serde_json::from_value(head).unwrap();
    assert_eq!(meta.last_run_spend_limit, Some(first_detail.clone()));
    fixture.tick(START + 59_999).await;
    assert_eq!(fixture.executor.budget.requests.lock().unwrap().len(), 2);
    fixture.tick(START + 60_000).await;
    assert_eq!(fixture.actor.spend_deadline(), Some(RESET));
    assert_eq!(fixture.count_sends(), 0);
    let request = crate::store_reads::StoreReadRequest::RunResult(RunId(RUN.into()));
    let crate::store_reads::StoreReadOutcome::Served(reply) =
        fixture.actor.store_read(&request).await
    else {
        panic!("the actor must answer its paused run's snapshot")
    };
    let crate::store_reads::StoreReadReply::RunResult(Ok(result)) = *reply else {
        panic!("expected a run result")
    };
    let latest = result.spend_limit.unwrap();
    assert_eq!(latest.limit, changed_limit);
    assert_eq!(latest.card_id, None);
    let head = fixture.head_sample("refused").await;
    assert_eq!(
        head["last_run_spend_limit"],
        serde_json::to_value(&latest).unwrap()
    );
    assert!(head["last_run_spend_limit"].get("card_id").is_none());
    let closed = crate::store_head::build(&fixture.actor.session, &fixture.parts, false)
        .await
        .unwrap();
    assert_eq!(closed.reply.last_run_spend_limit, Some(first_detail));
    let durable = served(&fixture.actor.session, &fixture.parts, &fixture.bus).await;
    assert_eq!(durable.status["spend_limit"], first.status["spend_limit"]);
    assert_eq!(durable.events, first.events);
    fixture.tick(RESET).await;
    assert_eq!(fixture.count_sends(), 1);
    assert_eq!(
        *fixture.executor.requests.lock().unwrap(),
        *baseline.executor.requests.lock().unwrap()
    );
    assert_eq!(fixture.actor.spend_deadline(), None);
    let completed = fixture.sample("resumed").await;
    assert_eq!(completed.result["state"], "completed");
    assert!(completed.result.get("spend_limit").is_none());
    let head = fixture.head_sample("resumed").await;
    assert_eq!(head["last_run_state"]["state"], "completed");
    assert!(head.get("last_run_spend_limit").is_none());
    let requests = fixture.executor.budget.requests.lock().unwrap();
    assert_eq!(requests.len(), 4);
    assert_eq!(requests[0].request_id, RUN);
    assert_eq!(requests[0].est_cost_nanos, 0);
    assert!(requests[1..]
        .iter()
        .all(|request| request.request_id == format!("{RUN}:step-1")
            && request.hold_id.as_deref() == Some("example-hold")));
    assert_eq!(requests[1], requests[2]);
    assert_eq!(requests[2], requests[3]);
    assert_eq!(
        requests[1].est_cost_nanos,
        (fixture.executor.requests.lock().unwrap()[0].len() as u64 / 4 + 8192) * 1000
    );
    assert_eq!(
        *fixture.executor.budget.released.lock().unwrap(),
        [(RUN.into(), "example-hold".into())]
    );
}

#[tokio::test]
async fn spend_limit_writer_admission_starts_without_an_account_and_refreezes_on_offer() {
    let mut fixture = Fixture::new(
        "admission",
        Lane::Admission,
        vec![BudgetReply::answer(Verdict::allow())],
    )
    .await;
    fixture.start().await;
    assert_eq!(fixture.count_sends(), 0);
    assert!(
        fixture
            .actor
            .session
            .head()
            .features
            .iter()
            .any(|feature| { feature == broca_records::floor::LOGICAL_SERVICE_TIER_FEATURE }),
        "a fresh Standard run has the feature floor even while spending is paused"
    );
    let sample = fixture.sample("admission").await;
    assert_eq!(sample.result["reason"], "spend_limit");
    assert!(sample.result["spend_limit"].get("causes").is_none());
    let (_, pause) = fixture
        .actor
        .session
        .newest_pause(RUN)
        .await
        .unwrap()
        .unwrap();
    let detail = &pause.spend_limit.as_ref().unwrap().detail;
    assert_eq!(detail.limit.spent_nanos, 21);
    assert!(detail.causes.is_none());
    assert!(fixture.actor.live_spend_limit().unwrap().causes.is_none());
    assert!(sample.result.get("auth_selection").is_none());
    assert!(fixture
        .actor
        .latest_admission()
        .unwrap()
        .unwrap()
        .auth_selection
        .is_none());
    fixture.tick(START + 60_000).await;
    assert_eq!(
        fixture.actor.live_spend_limit().unwrap().limit.spent_nanos,
        22
    );
    assert_eq!(fixture.count_sends(), 0);
    fixture.tick(RESET).await;
    assert_eq!(fixture.count_sends(), 1);
    let records = fixture.actor.session.open_log_records().await.unwrap();
    assert!(records
        .iter()
        .any(|(_, record)| matches!(record, Record::AuthRefrozen(change) if change.run_id == RUN)));
}

#[tokio::test]
async fn marked_commands_spending_card_approval_does_not_wake_evidence_only_pause() {
    use broca_session_store::keys::Cipher;

    for cipher in [Cipher::None, Cipher::XChaCha20Poly1305] {
        for checkpoint in [false, true] {
            check_marked_card_approval(cipher, checkpoint).await;
        }
    }
}

async fn check_marked_card_approval(cipher: broca_session_store::keys::Cipher, checkpoint: bool) {
    use broca_session_store::record::PrepaidRefusal;

    let held = || BudgetReply::answer(Verdict::allow_with_hold("example-hold", RESET + 600_000));
    let mut fixture = Fixture::new(
        &format!("held-continuation-{cipher:?}-{checkpoint}"),
        Lane::Continuation,
        vec![held(), held()],
    )
    .await;
    fixture.start().await;
    let timer = fixture.actor.spend_limit_timer.take().unwrap();
    let original = fixture.actor.session.open_log_records().await.unwrap();
    let backend: &'static MemoryBackend = Box::leak(Box::default());
    let mut stored = Session::create(
        backend,
        SessionAddr(ADDR.into()),
        triple(),
        &deployment().creating(cipher),
        false,
    )
    .await
    .unwrap();
    let mut attempt_seq = None;
    for (_, mut record) in original {
        match &mut record {
            Record::WriterOpened(_) => continue,
            Record::RunStart(start) => {
                assert!(start.refuse_spend_limit.is_none());
                let selection = start.auth_selection.as_mut().unwrap();
                selection["resolved_credential_id"] = selection["credential_id"].clone();
                selection["account_decision"]["routed_ref"] = json!("refused-route");
            }
            Record::Attempt(attempt) => {
                attempt_seq = Some(stored.next_seq());
                attempt.http_status = Some(402);
                attempt.prepaid_refusal = Some(Box::new(PrepaidRefusal {
                    credential_id: "credential-first-sign-in".into(),
                    routed_account: "first-sign-in".into(),
                    observed_at_ms: START + 2,
                    error: json!({
                        "class": "permanent", "status": 402, "message": "balance exhausted",
                        "provider_code": "billing_exhausted"
                    })
                    .into(),
                }));
            }
            Record::Pause(pause) => {
                let spend = pause.spend_limit.as_mut().unwrap();
                assert!(matches!(
                    spend.question,
                    SpendLimitQuestion::RoutingContinuation { .. }
                ));
                spend.question = SpendLimitQuestion::RoutingContinuation {
                    wall_attempt_seq: attempt_seq.unwrap(),
                };
                spend.request_id = fixture.executor.admission_id.clone();
            }
            _ => {}
        }
        stored.append(&[record], true).await.unwrap();
    }
    if checkpoint {
        stored.seal(None, START + 3).await.unwrap();
    }
    let persisted = stored.next_seq();
    stored.close().await.unwrap();
    fixture.backend = backend;
    fixture
        .executor
        .hold_continuation
        .store(true, Ordering::SeqCst);
    let questions = fixture.executor.walls.lock().unwrap().len();
    let checks = fixture.executor.budget.requests.lock().unwrap().len();
    let sends = fixture.count_sends();
    let mut fixture = fixture.reopen().await;
    let run = fixture.actor.unfinished_run().unwrap();
    assert_eq!(run.paused, Some(PauseReason::SpendLimit));
    assert!(run.start.as_ref().unwrap().refuse_spend_limit.is_none());
    assert_eq!(
        run.pending_prepaid_admission_id(),
        Some(fixture.executor.admission_id.as_str())
    );
    assert!(fixture.actor.spend_deadline().is_none());
    assert_only_writer_opened(&fixture.actor.session, persisted).await;
    let before = fixture.actor.session.next_seq();

    // Routing now allows the spending continuation. An ordinary paused run would see the
    // approval on its next poll.
    fixture
        .executor
        .hold_continuation
        .store(false, Ordering::SeqCst);
    // Exercise a wake that was already scheduled, not only the absence of a new timer.
    fixture.actor.spend_limit_timer = Some(timer);
    assert!(fixture
        .actor
        .spend_deadline()
        .is_some_and(|due| due <= RESET));
    fixture.tick(RESET).await;
    assert!(fixture.actor.spend_deadline().is_none());
    assert_eq!(fixture.actor.session.next_seq(), before);
    let (reply, result) = oneshot::channel();
    fixture.actor.handle(LineageCmd::ResumeHeld { reply }).await;
    assert_eq!(
        result.await.unwrap(),
        Err(unserved("resuming this stored run"))
    );
    fixture.actor.drain().await;
    assert_eq!(fixture.actor.session.next_seq(), before);
    let fixture = fixture.reopen().await;
    assert_only_writer_opened(&fixture.actor.session, before).await;
    assert_eq!(
        fixture.actor.unfinished_run().unwrap().paused,
        Some(PauseReason::SpendLimit)
    );
    assert_eq!(fixture.executor.rechecks.load(Ordering::SeqCst), 0);
    assert_eq!(fixture.executor.walls.lock().unwrap().len(), questions);
    assert_eq!(
        fixture.executor.budget.requests.lock().unwrap().len(),
        checks
    );
    assert_eq!(fixture.count_sends(), sends);
}

async fn assert_only_writer_opened(session: &Session<&MemoryBackend>, before: u64) {
    let records = session.open_log_records().await.unwrap();
    let added: Vec<_> = records.iter().filter(|(seq, _)| *seq >= before).collect();
    assert!(
        matches!(added.as_slice(), [(_, Record::WriterOpened(_))]),
        "{added:?}"
    );
}

#[tokio::test]
async fn spend_limit_writer_continuation_rebuilds_its_quota_question_after_reopen() {
    let mut fixture = Fixture::new(
        "continuation",
        Lane::Continuation,
        vec![
            BudgetReply::answer(Verdict::allow_with_hold("example-hold", RESET + 600_000)),
            BudgetReply::answer(Verdict::allow_with_hold("example-hold", RESET + 600_000)),
        ],
    )
    .await;
    fixture.start().await;
    assert_eq!(fixture.count_sends(), 1);
    fixture
        .executor
        .budget
        .release_lookups
        .lock()
        .unwrap()
        .push_back(BudgetReply::answer(Verdict::allow_with_hold(
            "example-hold",
            RESET + 600_000,
        )));
    let mut fixture = fixture.reopen().await;
    assert_eq!(fixture.actor.spend_deadline(), Some(START));
    // The pause field itself is unchanged, and the original ProviderError reader ignores the
    // added observation in its open JSON. No new record or pause member is needed to reopen it.
    let records = fixture.actor.session.open_log_records().await.unwrap();
    let pause = records
        .iter()
        .find_map(|(_, record)| match record {
            Record::Pause(pause) => Some(pause),
            _ => None,
        })
        .unwrap();
    let old: broca_protocol::ProviderError =
        serde_json::from_value(pause.error.as_ref().unwrap().parse()).unwrap();
    assert_eq!(
        old.account_continue.unwrap().routing_code,
        "spend_limit_reached"
    );
    fixture.tick(START).await;
    assert_eq!(fixture.count_sends(), 2);
    let walls = fixture.executor.walls.lock().unwrap();
    assert_eq!(walls.len(), 2);
    assert_eq!(walls[0], walls[1]);
    assert_eq!(walls[0].1, START + 2);
    assert_eq!(walls[0].2, Some(5));
    // The account refused the step once, and both questions say so. Counting the attempt again
    // after the restart would make it two refusals, and the run could never go on with this
    // account.
    assert_eq!(
        *fixture.executor.refusals.lock().unwrap(),
        [
            [Refusal::usage_limit("first-sign-in")],
            [Refusal::usage_limit("first-sign-in")]
        ]
    );
    let requests = fixture.executor.budget.requests.lock().unwrap();
    assert_eq!(requests.len(), 3);
    assert_eq!(requests[2].request_id, RUN);
    assert_eq!(requests[2].est_cost_nanos, 0);
    assert_eq!(
        *fixture.executor.budget.released.lock().unwrap(),
        [(RUN.into(), "example-hold".into())]
    );
    assert_eq!(
        *fixture.executor.budget.release_dispatch.lock().unwrap(),
        [broca_session_loop::spend_limit::ModelDispatch::Sent],
    );
}

/// A run waits at a spending limit for another account. When it's looked at again, routing says that
/// its model list is withdrawn. No approval can help the run then, so it ends with that error.
#[tokio::test]
async fn a_run_waiting_for_an_approval_ends_once_its_model_list_is_withdrawn() {
    let held = || BudgetReply::answer(Verdict::allow_with_hold("example-hold", RESET + 600_000));
    let replies = vec![held(), held()];
    let mut fixture = Fixture::new("list-withdrawn", Lane::Continuation, replies).await;
    fixture.start().await;
    let paused = fixture.actor.session.operations().run.as_ref().unwrap();
    assert_eq!(paused.paused, Some(broca_protocol::PauseReason::SpendLimit));
    let withdrawn = &fixture.executor.list_withdrawn;
    withdrawn.store(true, Ordering::SeqCst);
    fixture.tick(START + 60_000).await;
    assert_eq!(fixture.executor.walls.lock().unwrap().len(), 2);
    let records = fixture.actor.session.open_log_records().await.unwrap();
    let Some((_, Record::RunEnd(end))) = records
        .iter()
        .rev()
        .find(|(_, record)| matches!(record, Record::RunEnd(_)))
    else {
        panic!("the run waits on: {records:?}");
    };
    assert_eq!(end.reason, broca_protocol::RunFinishReason::Error);
    let error = end.error.as_ref().unwrap().parse();
    assert_eq!(error, serde_json::to_value(list_withdrawn()).unwrap());
    assert_eq!(fixture.actor.spend_deadline(), None);
    assert_eq!(fixture.count_sends(), 1);
}

#[tokio::test]
async fn spend_limit_writer_outage_holds_a_definite_pause_but_removal_releases_it() {
    let mut fixture = Fixture::new(
        "removed",
        Lane::Api,
        vec![
            BudgetReply::answer(Verdict::allow_with_hold("example-hold", RESET + 600_000)),
            BudgetReply::answer(Verdict::Refuse { limit: limit(20) }),
            BudgetReply::Unavailable,
            BudgetReply::Unavailable,
            BudgetReply::Removed,
        ],
    )
    .await;
    fixture.start().await;
    let mut fixture = fixture.reopen().await;
    fixture.tick(START).await;
    assert_eq!(fixture.count_sends(), 0);
    fixture.tick(START + 60_000).await;
    assert_eq!(fixture.count_sends(), 0);
    assert_eq!(fixture.actor.spend_deadline(), Some(RESET));
    fixture.tick(RESET).await;
    assert_eq!(fixture.count_sends(), 1);
}

#[tokio::test]
async fn a_cancelled_spending_start_still_acknowledges_admission() {
    let mut f = Fixture::new("cancel-at-entry", Lane::Admission, vec![]).await;
    f.executor.cancel_on_entry.store(true, Ordering::SeqCst);
    let reply = f.begin(RUN, broca_protocol::Delivery::Queue).await;
    f.actor.run_to_end().await;
    assert!(matches!(reply.await.unwrap(), SendOutcome::Active { run_id, .. } if run_id.0==RUN));
    let run = f.actor.session.operations().run.as_ref().unwrap();
    assert_eq!(
        run.finished,
        Some(broca_protocol::RunFinishReason::Cancelled)
    );
    assert_eq!(run.paused, None);
    assert_eq!(f.count_sends(), 0);
    assert_eq!(f.executor.rechecks.load(Ordering::SeqCst), 0);
    assert_unused_admission(&f, Some(RUN)).await;
    assert!(f.executor.budget.requests.lock().unwrap().is_empty());
}

/// This fixture has no routing service. Check the bytes it would need after a
/// crash. The service test separately checks the actual release and its ID.
async fn assert_unused_admission(f: &Fixture, expected: Option<&str>) {
    let backend = f.backend.power_loss();
    let saved = Session::load(&backend, SessionAddr(ADDR.into()), &triple(), &deployment())
        .await
        .unwrap();
    let rows = saved.open_log_records().await.unwrap();
    let mut starts = rows.iter().filter_map(|(_, record)| match record {
        Record::RunStart(start) if start.run_id == RUN => Some(start),
        _ => None,
    });
    let start = starts.next().expect("missing the synced start");
    assert_eq!(start.abandoned_routing_admission(), expected);
    assert!(starts.next().is_none());
    assert!(!rows
        .iter()
        .any(|(_, record)| matches!(record, Record::Pause(p) if p.run_id == RUN)));
    assert_eq!(
        rows.iter()
            .filter(|(_, record)| matches!(record, Record::RunEnd(e) if e.run_id == RUN))
            .count(),
        1
    );
}

#[tokio::test]
async fn spend_limit_stop_after_the_executor_decided_to_park_is_not_lost() {
    use broca_records::record::RunCancelAt;
    for at in [
        None,
        Some(RunCancelAt::Now),
        Some(RunCancelAt::StepBoundary),
    ] {
        check_handoff(at, false).await;
    }
}

#[tokio::test]
async fn spend_limit_stop_during_a_failed_recheck_still_ends_the_turn() {
    use broca_records::record::RunCancelAt;
    for at in [RunCancelAt::Now, RunCancelAt::StepBoundary] {
        check_handoff(Some(at), true).await;
    }
}

#[tokio::test]
async fn spend_limit_interrupt_during_a_failed_recheck_starts_the_replacement() {
    check_handoff(None, true).await;
}

async fn check_handoff(at: Option<broca_records::record::RunCancelAt>, failed_recheck: bool) {
    let label = match (failed_recheck, at.is_some()) {
        (false, _) => "cancel-handback",
        (true, true) => "cancel-recheck",
        (true, false) => "interrupt-recheck",
    };
    let mut f = Fixture::new(label, Lane::Admission, vec![]).await;
    if failed_recheck {
        f.start().await;
        f.actor.arm_spend_limit(true).await;
    }
    let (ready, mut parked) = oneshot::channel();
    let (release, wait) = oneshot::channel();
    *f.executor.pause_return.lock().unwrap() = Some((ready, wait));
    let started = if failed_recheck {
        f.actor.wake_spend_limit().await;
        None
    } else {
        Some(f.begin(RUN, broca_protocol::Delivery::Queue).await)
    };
    // Let the loop finish deciding what to return. The actor can still take a
    // command before the task hands back its result.
    loop {
        let active = f.actor.run.as_mut().unwrap();
        tokio::select! {
            ready = &mut parked => { ready.unwrap(); break; }
            req = active.link.next() => f.actor.serve_request(req.unwrap()).await,
        }
    }
    if let Some(started) = started {
        assert!(matches!(started.await.unwrap(), SendOutcome::Active { .. }));
    }
    assert_eq!(
        f.actor.session.operations().run.as_ref().unwrap().paused,
        Some(PauseReason::SpendLimit)
    );
    if let Some(point) = at {
        assert_eq!(
            f.actor.cancel(&RunId(RUN.into()), point).await,
            CancelOutcome::Ack
        );
    } else {
        let reply = f
            .begin("replacement", broca_protocol::Delivery::Interrupt)
            .await;
        let queued = reply.await.unwrap();
        assert!(matches!(queued, SendOutcome::Pending { .. }), "{queued:?}");
    }
    release.send(()).unwrap();
    f.actor.run_to_end().await;
    let records = f.actor.session.open_log_records().await.unwrap();
    let terminal: Vec<_> = records
        .iter()
        .filter_map(|(_, r)| match r {
            Record::RunEnd(end) if end.run_id == RUN => Some(end.reason),
            _ => None,
        })
        .collect();
    assert_eq!(
        terminal,
        [broca_protocol::RunFinishReason::Cancelled],
        "Stop ({at:?}) or the queued interrupt must finish the original turn exactly once"
    );
    assert_eq!(f.count_sends(), 0);
    assert_eq!(
        f.executor.rechecks.load(Ordering::SeqCst),
        usize::from(failed_recheck)
    );
    assert!(f.actor.session.operations().queue.is_empty());
    if at.is_some() {
        assert!(f.actor.spend_deadline().is_none());
    } else {
        let run = f.actor.session.operations().run.as_ref().unwrap();
        assert_eq!(run.run_id, "replacement");
        assert_eq!(run.paused, Some(PauseReason::SpendLimit));
    }
}

#[tokio::test]
async fn spend_limit_failed_cancellation_waits_for_reopen_instead_of_spinning() {
    let mut f = Fixture::new("cancel-failed", Lane::Admission, vec![]).await;
    f.start().await;
    assert!(f.actor.spend_deadline().is_some());
    f.executor.fail_cancellation.store(true, Ordering::SeqCst);
    let interrupt = f
        .begin("replacement", broca_protocol::Delivery::Interrupt)
        .await;
    assert!(matches!(
        interrupt.await.unwrap(),
        SendOutcome::Pending { .. }
    ));
    f.actor.run_current_to_end().await;
    assert!(!f.executor.fail_cancellation.load(Ordering::SeqCst));
    assert!(f.actor.interrupt_waits_on_pause());
    assert!(f.actor.run.is_none(), "do not start the failed job again");
    assert!(
        f.actor.spend_deadline().is_none(),
        "the old turn cannot wake ahead of its replacement"
    );

    let mut f = f.reopen().await;
    f.actor.run_to_end().await;
    let records = f.actor.session.open_log_records().await.unwrap();
    assert_eq!(records.iter().filter(|(_,r)| matches!(r, Record::RunEnd(end) if end.run_id == RUN && end.reason == broca_protocol::RunFinishReason::Cancelled)).count(), 1);
    assert_eq!(f.actor.unfinished_run().unwrap().run_id, "replacement");
    assert!(f.actor.spend_deadline().is_some());
    assert_eq!(f.count_sends(), 0);
    assert_eq!(f.executor.rechecks.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn spend_limit_writer_cancels_the_paused_run_without_another_verdict() {
    let mut fixture = Fixture::new(
        "cancel",
        Lane::Api,
        vec![
            BudgetReply::answer(Verdict::allow_with_hold("example-hold", RESET + 600_000)),
            BudgetReply::answer(Verdict::Refuse { limit: limit(20) }),
        ],
    )
    .await;
    fixture.start().await;
    fixture.actor.end_paused().await;
    fixture.actor.run_current_to_end().await;
    assert_eq!(fixture.count_sends(), 0);
    let served = served(&fixture.actor.session, &fixture.parts, &fixture.bus).await;
    assert_eq!(served.result["state"], "cancelled");
    let budget = &fixture.executor.budget;
    // The run ends independently of cleanup. The owner's notify_one stores a permit
    // even if the release already answered before the waiter was created.
    broca_test_support::wait_for(
        "release of the cancelled run's hold",
        budget.release_answered.notified(),
        || format!("released holds: {:?}", budget.released.lock().unwrap()),
    )
    .await;
    assert_eq!(budget.requests.lock().unwrap().len(), 2);
    assert_eq!(
        *budget.released.lock().unwrap(),
        [(RUN.into(), "example-hold".into())]
    );
}

#[tokio::test]
async fn spend_limit_writer_does_not_consult_the_owner_for_a_subscription() {
    let mut fixture = Fixture::new("subscription", Lane::Subscription, vec![]).await;
    fixture.start().await;
    assert_eq!(fixture.count_sends(), 1);
    assert!(fixture.executor.budget.requests.lock().unwrap().is_empty());
}

/// A run that `lane` paused after `records` ledger records. With `sealed`, those were sealed
/// before the pause, and the session was opened again since.
async fn paused_after(
    lane: Lane,
    replies: Vec<BudgetReply>,
    records: usize,
    sealed: bool,
) -> Fixture {
    let name = format!("pause-cost-{}-{records}-{sealed}", lane as u8);
    let mut fixture = Fixture::new(&name, lane, replies).await;
    fixture.start().await;
    let session = &mut fixture.actor.session;
    let (_, pause) = session.newest_pause(RUN).await.unwrap().unwrap();
    // Stands in for the records of the run's earlier steps. A long run's are sealed while it
    // still runs; its pause comes after them.
    let step = Record::StructuredDowngraded(broca_session_store::record::StructuredDowngraded {
        run_id: RUN.into(),
    });
    session.append(&vec![step; records], true).await.unwrap();
    if sealed {
        session.seal(None, START).await.unwrap();
    }
    session
        .append(&[Record::Pause((*pause).clone())], true)
        .await
        .unwrap();
    if sealed {
        // The closed session shares the store with the new one, so its reads would be counted.
        fixture.finish_background_reads().await;
        fixture = fixture.reopen().await;
    }
    fixture
}

/// The stored bytes `backend` has read so far, from sealed history and from the open log.
fn stored_bytes_read(backend: &MemoryBackend) -> [usize; 2] {
    [backend.object_bytes_read(), backend.log_bytes_read()]
}

/// A run can wait at a spending limit for as long as the limit's period lasts, and its actor
/// checks once a minute whether it may go on. Everything the check needs is in memory, so it
/// reads nothing stored, however long the run is: every send, read and stop of the session waits
/// while it reads.
#[tokio::test]
async fn spend_limit_check_of_a_waiting_run_reads_nothing_stored() {
    let refuse = || BudgetReply::answer(Verdict::Refuse { limit: limit(21) });
    let hold = || BudgetReply::answer(Verdict::allow_with_hold("example-hold", RESET + 600_000));
    let allow = || BudgetReply::answer(Verdict::allow());
    let mut read = Vec::new();
    // The question is the spending service's own, or routing's about moving to another account.
    // A continuation reads the step's attempts too; a process that opened the session after
    // they were sealed has them only in storage, so it is measured in the process that paused.
    for (lane, sealed) in [
        (Lane::Api, true),
        (Lane::Api, false),
        (Lane::Continuation, false),
    ] {
        for records in [1_000, 50_000] {
            let replies = match (lane, sealed) {
                (Lane::Continuation, _) => vec![allow()],
                // The new process asks for the run's hold again.
                (_, true) => vec![hold(), refuse(), hold(), refuse(), refuse()],
                (_, false) => vec![hold(), refuse(), refuse(), refuse()],
            };
            let mut fixture = paused_after(lane, replies, records, sealed).await;
            fixture
                .executor
                .hold_continuation
                .store(true, Ordering::SeqCst);
            let sends = fixture.count_sends();
            if !sealed {
                fixture.actor.arm_spend_limit(true).await;
            }
            // The check at the open asks at once; the next is the one the minute timer makes.
            fixture.tick(START).await;
            assert_eq!(fixture.executor.rechecks.load(Ordering::SeqCst), 1);
            fixture.finish_background_reads().await;
            let before = stored_bytes_read(fixture.backend);
            fixture.tick(START + 60_000).await;
            let after = stored_bytes_read(fixture.backend);
            let bytes = [after[0] - before[0], after[1] - before[1]];
            read.push((lane as u8, sealed, records, bytes));
            assert_eq!(fixture.executor.rechecks.load(Ordering::SeqCst), 2);
            assert_eq!(*fixture.executor.recheck_waited.lock().unwrap(), Some(true));
            assert_eq!(fixture.count_sends(), sends);
            let _ = std::fs::remove_dir_all(&fixture.root);
        }
    }
    assert!(
        read.iter().all(|(_, _, _, bytes)| *bytes == [0, 0]),
        "[sealed, log] bytes read by one check, by (lane, sealed, records): {read:?}"
    );
}

/// A pause for an account limit or a sign-in is found in memory too. Only the attempt that met
/// the account limit can need storage, when it was sealed before the session was opened: then
/// one block is read for it, not the run.
#[tokio::test]
async fn account_pauses_of_a_long_run_are_found_without_reading_the_run() {
    let mut read = Vec::new();
    for lane in [Lane::AccountLimit, Lane::AuthRequired] {
        for sealed in [true, false] {
            for records in [1_000, 50_000] {
                let mut fixture = paused_after(lane, Vec::new(), records, sealed).await;
                fixture.finish_background_reads().await;
                let before = stored_bytes_read(fixture.backend);
                let pause = match lane {
                    Lane::AccountLimit => fixture.actor.current_account_limit().await,
                    _ => fixture.actor.current_sign_in().await,
                };
                assert!(pause.unwrap().is_some());
                let after = stored_bytes_read(fixture.backend);
                let bytes = [after[0] - before[0], after[1] - before[1]];
                read.push((lane as u8, sealed, records, bytes));
                let _ = std::fs::remove_dir_all(&fixture.root);
            }
        }
    }
    println!("[sealed, log] bytes read, by (lane, sealed, records): {read:?}");
    for (lane, sealed, _, bytes) in &read {
        let bound = if *lane == Lane::AccountLimit as u8 && *sealed {
            32 * 1024
        } else {
            0
        };
        assert!(
            bytes[0] + bytes[1] <= bound,
            "[sealed, log] bytes read, by (lane, sealed, records): {read:?}"
        );
    }
}

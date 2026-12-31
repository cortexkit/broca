//! Timed account pauses through both lease-owning actors, with a shared controllable clock.
use super::super::queued_unreadable_tests::Interrupted;
use super::*;
use crate::serve::ServeHandler;
use broca_core::{Clock, Provider, StubToolPlane};
use broca_protocol::{error::AccountContinueAnswer, provider::ProviderControl, StepId};
use broca_session_loop::account_move::{AccountContinue, Answer, Move, Wall};
use broca_session_loop::parts::SharedParts;
use broca_session_loop::writer::Writer;
use broca_session_store::keys::{Cipher, DeploymentKey};
use serde_json::{json, Value};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

const RESET: u64 = 61_000;

/// The module that owns the comparisons' chats, as its route would attest it.
fn owner() -> broca_protocol::BindPrincipal {
    broca_protocol::BindPrincipal::Reserved {
        module_id: "prefrontal-core".into(),
    }
}

mod harness_freeze;
mod stop_all;

#[tokio::test]
async fn run_awaits_account_pause_keeps_the_future_floor_on_all_surfaces() {
    let side = Side::new(true).await;
    let now = crate::store_awaits::now_ms();
    side.set_time(now);
    side.executor
        .provider
        .reset_at
        .store(now + 60_000, Ordering::SeqCst);
    side.executor
        .provider
        .accepted_at
        .store(now, Ordering::SeqCst);
    assert!(matches!(
        side.send("r1", broca_protocol::Delivery::Queue).await,
        SendOutcome::Active { .. }
    ));
    side.executor.provider.release_limit.notify_one();
    side.idle().await;
    let body = crate::store_actor::awaits_tests::prove(
        &side.registry,
        &side.key,
        "account-limit.after",
        Some(("paused", "runner", Some("account_limit"))),
    )
    .await;
    assert_eq!(body["awaits"]["next_ms"], body["resume_not_before_ms"]);
    assert!(body["awaits"]["next_ms"].as_u64().unwrap() > now);
    side.stop().await;
}

struct Limited {
    reset_at: std::sync::atomic::AtomicU64,
    accepted_at: std::sync::atomic::AtomicU64,
    require_bind: AtomicBool,
    bound: AtomicBool,
    clock: Clock,
    calls: AtomicUsize,
    quota_calls: AtomicUsize,
    routing_enabled: AtomicBool,
    release_limit: Arc<Notify>,
    release_success: Arc<Notify>,
    sent: std::sync::Mutex<Vec<(StepId, Vec<u8>)>>,
}

impl Limited {
    fn new(clock: Clock, first_call: usize) -> Self {
        Self {
            reset_at: std::sync::atomic::AtomicU64::new(RESET),
            accepted_at: std::sync::atomic::AtomicU64::new(1000),
            require_bind: AtomicBool::new(false),
            bound: AtomicBool::new(false),
            clock,
            calls: AtomicUsize::new(first_call),
            quota_calls: AtomicUsize::new(1),
            routing_enabled: AtomicBool::new(false),
            release_limit: Arc::default(),
            release_success: Arc::default(),
            sent: Default::default(),
        }
    }
}

#[async_trait]
impl Provider for Limited {
    fn bind_run_transport(&self, _: &BindIdentity) {
        self.bound.store(true, Ordering::SeqCst);
    }

    async fn step(
        &self,
        step: StepId,
        opts: &broca_protocol::request::CallOptions,
    ) -> mpsc::Receiver<NormalizedEvent> {
        self.step_with_runtime(
            step,
            Arc::new(opts.clone()),
            broca_core::provider::StepRuntime {
                cancel: Default::default(),
                deadline: None,
                seal: None,
                progress: None,
                first_attempt: 0,
                before_attempt: None,
                attempt_hook: None,
            },
        )
        .await
    }

    async fn step_with_runtime(
        &self,
        step: StepId,
        opts: Arc<broca_protocol::request::CallOptions>,
        runtime: broca_core::provider::StepRuntime,
    ) -> mpsc::Receiver<NormalizedEvent> {
        let bytes = self.render_request(&opts);
        self.sent.lock().unwrap().push((step, bytes.clone()));
        let limited =
            self.calls.fetch_add(1, Ordering::SeqCst) < self.quota_calls.load(Ordering::SeqCst);
        let window = self
            .routing_enabled
            .load(Ordering::SeqCst)
            .then_some("seven_day");
        let mut attempt: broca_protocol::ModelAttempt = serde_json::from_value(json!({
            "attempt": runtime.first_attempt, "request_body_len": bytes.len(),
            "request_body_sha256": broca_core::render::request_digest_hex(&bytes),
            "response_body_len": 0, "response_body_sha256": "0".repeat(64),
            "outcome": if limited {"http_error"} else {"complete"}, "ts_ms": self.clock.now_ms()
        }))
        .unwrap();
        if limited {
            attempt.account_observation.limit = Some(broca_protocol::AttemptAccountLimit {
                disposition: broca_protocol::provider::AccountLimitDisposition::ACCOUNT,
                observed_at_ms: self.clock.now_ms(),
                resets_at_ms: Some(self.reset_at.load(Ordering::SeqCst)),
                resets_at_source: Some("body".into()),
                limit_window: window.map(Into::into),
            });
        }
        let mut events = vec![NormalizedEvent::Control(ProviderControl::AttemptFinished {
            attempt,
        })];
        if limited {
            events.push(NormalizedEvent::Control(ProviderControl::Error {
                error: serde_json::from_value(
                    json!({"class":"transient", "message":"account window exhausted",
                    "status":429, "provider_code":"account_limit_exhausted", "resets_at_ms":self.reset_at.load(Ordering::SeqCst), "limit_window":window}),
                )
                .unwrap(),
                retries_used: 0,
            }));
        } else {
            events.extend(super::super::tests::text_step("answer", "done"));
        }
        let gate = if limited {
            self.release_limit.clone()
        } else {
            self.release_success.clone()
        };
        let (tx, rx) = mpsc::channel(32);
        tokio::spawn(async move {
            gate.notified().await;
            for event in events {
                if tx.send(event).await.is_err() {
                    break;
                }
            }
        });
        rx
    }
    fn reports_attempt_evidence(&self) -> bool {
        true
    }
    fn last_accepted_at_ms(&self, account: &str) -> Option<u64> {
        // An earlier successful request on this account left a cache that survives the reset.
        (account == "acct-a"
            && (!self.require_bind.load(Ordering::SeqCst) || self.bound.load(Ordering::SeqCst)))
        .then(|| self.accepted_at.load(Ordering::SeqCst))
    }
}

fn selection() -> broca_records::record::AuthSelection {
    serde_json::from_value(json!({"credential_id":"oauth:stub:work", "account_ref":"acct-a"}))
        .unwrap()
}

type FrozenRequest = (
    RunId,
    Option<broca_protocol::request::KeepWarm>,
    Option<broca_protocol::request::OnRestart>,
);

struct Executor {
    provider: Limited,
    refuse: AtomicBool,
    /// Refuses the next run's admission with a dependency that is only briefly unavailable.
    refuse_transient: AtomicBool,
    network: Arc<AtomicBool>,
    signed_out: AtomicBool,
    requests: std::sync::Mutex<Vec<FrozenRequest>>,
    routing: std::sync::Mutex<std::collections::VecDeque<RouteReply>>,
    refuse_account: AtomicBool,
}

enum RouteReply {
    Refuse(AccountContinueAnswer),
    Offer,
}

fn routed_selection(account: &str, run_id: &str) -> broca_records::record::AuthSelection {
    serde_json::from_value(json!({
        "credential_id": format!("oauth:stub:{account}"), "auth_method": "oauth", "account_ref": account,
        "account_decision": {"path":"routed", "admission_id":run_id, "decision_id":account, "conversation_key":"routing-wait"}
    })).unwrap()
}

#[async_trait]
impl AccountContinue<Limited> for Executor {
    async fn ask(&self, wall: &Wall<'_>) -> Answer<Limited> {
        assert_eq!(wall.account, "acct-a");
        match self
            .routing
            .lock()
            .unwrap()
            .pop_front()
            .expect("scripted routing reply")
        {
            RouteReply::Refuse(refusal) => Answer::Stay(Some(refusal)),
            RouteReply::Offer => {
                let provider = Limited::new(self.provider.clock.clone(), 1);
                provider.release_success.notify_one();
                Answer::Move(Box::new(Move {
                    selection: routed_selection("acct-b", wall.run_id),
                    account: "acct-b".into(),
                    valid_until_ms: self.provider.clock.now_ms() + 60_000,
                    render: None,
                    context_limit: None,
                    provider,
                }))
            }
        }
    }

    fn adopted(&self, _: &broca_records::record::AuthSelection) {}
}

#[async_trait]
impl RunExecutor for Executor {
    fn network_check(&self) -> Option<Arc<dyn broca_core::network::NetworkCheck>> {
        use super::super::saved_reset_wait_tests::Switched;
        Some(Arc::new(Switched(Arc::clone(&self.network))))
    }

    async fn execute_on_store(
        &self,
        job: crate::executor::StoreRunJob,
        out: mpsc::Sender<OutputEvent>,
    ) -> crate::executor::StoreRunEnd {
        use crate::executor::{StoreRunEnd, StoreRunError, StoreRunMode};
        let crate::executor::StoreRunJob {
            mut req,
            mut control,
            mut writer,
            mut parts,
            mode,
            ..
        } = job;
        self.requests.lock().unwrap().push((
            req.run_id.clone(),
            req.keep_warm.clone(),
            req.on_restart,
        ));
        let result = async {
            if self.refuse_account.swap(false, Ordering::SeqCst) {
                return Err(StoreRunError::Admission(RunError::AccountSelectionRefused(
                    broca_core::AccountSelectionRefusal {
                        routing_code: "no_route".into(),
                        retry_after_s: Some(60),
                        resets_at_ms: Some(RESET),
                        routing_detail: Some(Box::new(
                            json!({"reason":"concurrency_full", "reset_at_ms":RESET}),
                        )),
                        decision_id: None,
                        class: broca_protocol::ErrorClass::Transient,
                    },
                )));
            }
            if self.refuse.swap(false, Ordering::SeqCst) {
                return Err(StoreRunError::Admission(RunError::Config(
                    "provider unavailable for resume".into(),
                )));
            }
            if self.refuse_transient.swap(false, Ordering::SeqCst) {
                return Err(StoreRunError::Admission(RunError::CredentialsUnavailable));
            }
            let routing_enabled = self.provider.routing_enabled.load(Ordering::SeqCst);
            let selection = if routing_enabled {
                routed_selection("acct-a", &req.run_id.0)
            } else {
                selection()
            };
            control.account_limit_pause = !routing_enabled;
            control.auth_selection = Some(selection.clone());
            let admission = if mode == StoreRunMode::Fresh {
                Some(
                    broca_session_loop::admit::admission(
                        &mut req,
                        &control,
                        &self.provider,
                        writer.operations(),
                        Some(1),
                    )
                    .map_err(StoreRunError::Admission)?,
                )
            } else {
                None
            };
            let now = || self.provider.clock.now_ms();
            let seams = broca_session_loop::run::Seams {
                ordered: None,
                steer_yields: None,
                provider: &self.provider,
                tools: &StubToolPlane::new(),
                bind: req.session.clone(),
                out: Some(&out),
                cancel: control.cancel.unwrap_or_default(),
                stop: control.stop_requested.unwrap_or_default(),
                held: None,
                approval: &AllowAll,
                hook_plane: None,
                now_ms: &now,
                session_address: None,
                compaction_plane: None,
                compaction_session: control.compaction_session,
                compaction_changes: true,
                keep_warm: None,
                account_reports: None,
                max_same_account_wait: Default::default(),
                auth_selection: Some(selection),
                step_progress: control.step_progress,
                accepting_drain: control.accepting_drain.clone(),
                model_call_ready: None,
                shutdown_seal: None,
                pause_for_auth_at_start: self.sign_in_error(),
                account_continue: routing_enabled.then_some(self as &dyn AccountContinue<Limited>),
            };
            match (admission, mode) {
                (Some(admission), _) => {
                    broca_session_loop::run::run(&mut writer, parts.as_mut(), admission, &seams)
                        .await
                }
                (_, StoreRunMode::Seal(cause)) => {
                    broca_session_loop::seal(&mut writer, parts.as_ref(), &seams, cause).await
                }
                _ => broca_session_loop::run::resume(&mut writer, parts.as_ref(), &seams).await,
            }
            .map_err(StoreRunError::Loop)
        }
        .await;
        StoreRunEnd { parts, result }
    }
}

struct Side {
    dir: std::path::PathBuf,
    key: BindIdentity,
    registry: LineageRegistry,
    executor: Arc<Executor>,
    store: bool,
}

impl Side {
    async fn open(
        dir: std::path::PathBuf,
        key: BindIdentity,
        store: bool,
        first_call: usize,
    ) -> Self {
        std::fs::create_dir_all(&dir).unwrap();
        let leases = Arc::new(FileLeaseStore::new(dir.join("leases")));
        let service =
            Arc::new(crate::retention::RetentionService::new(&dir, leases.clone()).unwrap());
        let executor = Arc::new(Executor {
            provider: Limited::new(service.clock.clone(), first_call),
            refuse: AtomicBool::new(false),
            refuse_transient: AtomicBool::new(false),
            network: Arc::new(true.into()),
            signed_out: AtomicBool::new(false),
            requests: Default::default(),
            routing: Default::default(),
            refuse_account: AtomicBool::new(false),
        });
        let runtime = crate::store_open::StoreRuntime::open(
            &dir,
            DeploymentKey::new(1, &[7; 32]).creating(Cipher::None),
            executor.clone(),
            IDLE,
        )
        .await
        .unwrap();
        let opener = crate::opener::DefaultOpener::new(
            leases,
            executor.clone(),
            std::sync::Arc::new(crate::store_open::StoreSlot::loaded(Arc::new(runtime))),
        )
        .with_idle_ttl(IDLE);
        let registry = LineageRegistry::new(Arc::new(opener));
        registry.set_retention_service(service);
        registry.enable_restart_resumes();
        registry.recover_store_crash_orphans().await.unwrap();
        Self {
            dir,
            key,
            registry,
            executor,
            store,
        }
    }
    async fn new(store: bool) -> Self {
        let dir = scratch_dir();
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("test-clock"), br#"{"now_ms":1000}"#).unwrap();
        let key = BindIdentity::new(dir.join("project"), "account-comparison", "s1");
        Self::open(dir, key, store, 0).await
    }
    fn set_time(&self, now: u64) {
        std::fs::write(
            self.dir.join("test-clock"),
            serde_json::to_vec(&json!({"now_ms":now})).unwrap(),
        )
        .unwrap();
        self.executor.provider.clock.refresh().unwrap();
    }
    async fn send(&self, run: &str, delivery: broca_protocol::Delivery) -> SendOutcome {
        self.send_ordered(run, delivery, None).await
    }
    async fn send_ordered(
        &self,
        run: &str,
        delivery: broca_protocol::Delivery,
        order: Option<broca_protocol::DeliveryOrder>,
    ) -> SendOutcome {
        self.send_text(run, "hello", delivery, order).await
    }
    async fn send_text(
        &self,
        run: &str,
        text: &str,
        delivery: broca_protocol::Delivery,
        order: Option<broca_protocol::DeliveryOrder>,
    ) -> SendOutcome {
        let mut request = request(text);
        request.principal = Some(owner());
        request.tools = None;
        request.policy_allowed.clear();
        request.on_restart = Some(broca_protocol::request::OnRestart::Resume);
        self.registry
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
                    run_id: Some(RunId(run.into())),
                    request: Box::new(request),
                    kind: RunKind::FreshOrResume,
                    key: SendKey::SendId(run.into()),
                    skip_materialization: false,
                    delivery,
                    plan: None,
                    order: order.map(Box::new),
                },
            )
            .await
            .unwrap()
    }
    async fn idle(&self) {
        broca_test_support::wait_until("account actor parks", || async {
            match self.registry.route_status(&self.key).await.unwrap() {
                LineageStatus::Idle => Ok(()),
                other => Err(format!("{other:?}")),
            }
        })
        .await;
    }
    async fn state(&self, run: &str) -> Value {
        serde_json::to_value(
            self.registry
                .run_status(&self.key, RunId(run.into()))
                .await
                .unwrap(),
        )
        .unwrap()
    }
    async fn undelivered_steers(&self, run: &str) -> Vec<String> {
        let runtime = self.registry.store_runtime().unwrap();
        let class = runtime.class_of(&self.key).unwrap().unwrap();
        let view = runtime
            .durable_view(&self.registry, &self.key, "account pause test")
            .await
            .unwrap()
            .unwrap();
        let parts = runtime.parts_for(class, view.head().cipher());
        crate::store_status::run_facts(&view, parts, run, true, None)
            .await
            .unwrap()
            .unwrap()
            .state
            .undelivered_steers
            .unwrap_or_default()
    }
    async fn wait_state(&self, run: &str, state: &str) -> Value {
        broca_test_support::wait_until("account run state", || async {
            let value = self.state(run).await;
            if value["state"] == state {
                Ok(value)
            } else {
                Err(format!(
                    "store={}, run={run}, expected={state}: {value}",
                    self.store
                ))
            }
        })
        .await
    }
    async fn paused(&self) {
        assert!(matches!(
            self.send("r1", broca_protocol::Delivery::Queue).await,
            SendOutcome::Active { .. }
        ));
        self.release_limit_and_park().await;
    }
    async fn release_limit_and_park(&self) {
        self.executor.provider.release_limit.notify_one();
        let state = self.wait_state("r1", "paused").await;
        assert_eq!(state["reason"], "account_limit");
        assert_eq!(state["resume_not_before_ms"], RESET);
        self.idle().await;
        // The head shows the same resume time while the run is paused, in the session store,
        // where heads live. Today's storage leaves the optional member out of its head.
        let head = self
            .registry
            .head_for(&self.key, None, &broca_protocol::SendScope::default())
            .await
            .unwrap();
        let last = head.last_run_state.expect("the paused run is the latest");
        assert_eq!(last.state, "paused");
        assert_eq!(last.reason.as_deref(), Some("account_limit"));
        assert_eq!(
            last.resume_not_before_ms,
            self.store.then_some(RESET),
            "store={}",
            self.store
        );
    }
    async fn calls(&self, expected: usize) {
        broca_test_support::wait_until("account provider entered", || async {
            let calls = self.executor.provider.calls.load(Ordering::SeqCst);
            if calls == expected {
                Ok(())
            } else {
                Err(format!("calls={calls}, expected={expected}"))
            }
        })
        .await;
    }
    async fn stop(&self) {
        assert!(
            self.registry
                .stop_and_seal_with_budget(Duration::ZERO, broca_test_support::EVENT_HANG_GUARD)
                .await
        );
    }

    async fn records(&self) -> Vec<Value> {
        let mut result = Vec::new();
        if self.store {
            use broca_session_store::{
                backend::{LocalBackend, SessionAddr},
                record::Record,
            };
            let runtime = self.registry.store_runtime().unwrap();
            let class = runtime.class_of(&self.key).unwrap().unwrap();
            let session = Session::load(
                LocalBackend::new(class.store_root(&self.dir)),
                SessionAddr(broca_core::session_addr(&self.key)),
                &crate::store_open::triple(&self.key),
                runtime.deployment(),
            )
            .await
            .unwrap();
            for (_, record) in session.records_from(0).await.unwrap() {
                match record {
                    Record::RunStart(start) => result.push(json!([
                        "start",
                        start.run_id,
                        start.keep_warm,
                        start.on_restart
                    ])),
                    Record::Pause(pause) => result.push(json!([
                        "pause",
                        pause.run_id,
                        pause.reason,
                        pause.error,
                        normalized_pause((pause.account_limit).map(|json| json.parse()))
                    ])),
                    Record::Resumed(resumed) => result.push(json!(["resume", resumed.run_id])),
                    Record::RunEnd(end) => result.push(json!([
                        "end",
                        end.run_id,
                        end.reason,
                        end.error
                            .as_ref()
                            .map(|error| error.parse()["provider_code"].clone())
                    ])),
                    _ => {}
                }
            }
        }
        result
    }
}

impl Drop for Side {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

const ROUTING_NOW: u64 = 2_000_000_000_000;

fn concurrency_refusal(until_ms: Option<u64>) -> RouteReply {
    RouteReply::Refuse(AccountContinueAnswer {
        routing_code: "no_route".into(),
        until_ms,
        reason: Some("concurrency_full".into()),
        spend_limit: None,
    })
}

fn script_routing(side: &Side, replies: impl IntoIterator<Item = RouteReply>) {
    let provider = &side.executor.provider;
    provider.routing_enabled.store(true, Ordering::SeqCst);
    provider
        .reset_at
        .store(ROUTING_NOW + 86_400_000, Ordering::SeqCst);
    provider.quota_calls.store(2, Ordering::SeqCst);
    side.executor.routing.lock().unwrap().extend(replies);
}

async fn start_routed_run(side: &Side) {
    side.set_time(ROUTING_NOW);
    assert!(matches!(
        side.send("r1", broca_protocol::Delivery::Queue).await,
        SendOutcome::Active { .. }
    ));
    side.executor.provider.release_limit.notify_one();
    side.idle().await;
}

#[tokio::test]
async fn routing_wait_uses_the_reset_or_cap_and_moves_after_the_wake() {
    for (reset_in, wait_ms) in [(60_000, 60_000), (40 * 60_000, 30 * 60_000)] {
        let side = Side::new(true).await;
        let reset = ROUTING_NOW + reset_in;
        let deadline = ROUTING_NOW + wait_ms;
        script_routing(&side, [concurrency_refusal(Some(reset)), RouteReply::Offer]);
        start_routed_run(&side).await;
        let state = side.state("r1").await;
        assert_eq!(state["state"], "paused", "{state}");
        assert_eq!(state["pause_reason"], "account_limit");
        assert_eq!(state["resume_not_before_ms"], deadline);
        assert_eq!(state["awaits"]["party"], "runner");
        assert_eq!(state["awaits"]["next_ms"], deadline);
        assert_eq!(state["error"]["account_continue"]["until_ms"], reset);
        assert_eq!(state["error"]["resets_at_ms"], ROUTING_NOW + 86_400_000);
        side.set_time(deadline - 1);
        side.idle().await;
        assert_eq!(side.executor.provider.calls.load(Ordering::SeqCst), 1);
        side.set_time(deadline);
        side.calls(2).await;
        side.executor.provider.release_limit.notify_one();
        side.wait_state("r1", "completed").await;
        assert!(side.executor.routing.lock().unwrap().is_empty());
        assert_eq!(
            side.state("r1").await["auth_selection"],
            "oauth:stub:acct-b"
        );
        side.stop().await;
    }
}

#[tokio::test]
async fn routing_wait_survives_stop_and_reopen_but_a_second_refusal_ends_the_step() {
    let side = Side::new(true).await;
    let reset = ROUTING_NOW + 60_000;
    script_routing(&side, [concurrency_refusal(Some(reset))]);
    start_routed_run(&side).await;
    assert_eq!(side.state("r1").await["state"], "paused");
    side.stop().await;
    let reopened = Side::open(side.dir.clone(), side.key.clone(), true, 1).await;
    let second_reset = reset + 60_000;
    script_routing(&reopened, [concurrency_refusal(Some(second_reset))]);
    reopened.registry.actor_for(&reopened.key).await.unwrap();
    reopened.idle().await;
    assert_eq!(reopened.state("r1").await["resume_not_before_ms"], reset);
    assert_eq!(reopened.executor.provider.calls.load(Ordering::SeqCst), 1);
    reopened.set_time(reset);
    reopened.calls(2).await;
    reopened.executor.provider.release_limit.notify_one();
    reopened.idle().await;
    let status = reopened.state("r1").await;
    assert_eq!(status["state"], "error", "{status}");
    assert_eq!(
        status["error"]["account_continue"],
        json!({
            "routing_code": "no_route", "reason": "concurrency_full", "until_ms": second_reset,
        })
    );
    let records = reopened.records().await;
    let kinds: Vec<_> = records
        .iter()
        .map(|record| record[0].as_str().unwrap())
        .collect();
    assert_eq!(kinds, ["start", "pause", "resume", "end"]);
    reopened.stop().await;
}

#[tokio::test]
async fn routing_wait_cancels_without_another_provider_call() {
    let side = Side::new(true).await;
    let reset = ROUTING_NOW + 60_000;
    script_routing(&side, [concurrency_refusal(Some(reset))]);
    start_routed_run(&side).await;
    assert_eq!(side.state("r1").await["state"], "paused");
    assert_eq!(
        side.registry
            .route_cancel(&side.key, RunId("r1".into()))
            .await
            .unwrap(),
        crate::actor::CancelOutcome::Ack
    );
    side.wait_state("r1", "cancelled").await;
    side.set_time(reset);
    side.idle().await;
    assert_eq!(side.executor.provider.calls.load(Ordering::SeqCst), 1);
    assert!(!side
        .registry
        .idle_holds(&side.key)
        .contains(&"account_limit_pause"));
    side.stop().await;
}

#[tokio::test]
async fn routing_refusal_without_a_future_concurrency_reset_ends_at_once() {
    for (refusal, answer) in [
        (
            concurrency_refusal(None),
            json!({"routing_code":"no_route", "reason":"concurrency_full"}),
        ),
        (
            concurrency_refusal(Some(ROUTING_NOW - 1)),
            json!({"routing_code":"no_route", "reason":"concurrency_full", "until_ms":ROUTING_NOW - 1}),
        ),
        (
            RouteReply::Refuse(AccountContinueAnswer {
                routing_code: "no_route".into(),
                reason: Some("no_compatible_account".into()),
                until_ms: None,
                spend_limit: None,
            }),
            json!({"routing_code":"no_route", "reason":"no_compatible_account"}),
        ),
    ] {
        let side = Side::new(true).await;
        script_routing(&side, [refusal]);
        start_routed_run(&side).await;
        let state = side.state("r1").await;
        assert_eq!(state["state"], "error", "{state}");
        assert_eq!(state["error"]["account_continue"], answer);
        assert_eq!(side.executor.provider.calls.load(Ordering::SeqCst), 1);
        side.stop().await;
    }
}

#[tokio::test]
async fn ordered_admission_refusal_status_keeps_routing_detail() {
    let side = Side::new(true).await;
    side.executor.refuse_account.store(true, Ordering::SeqCst);
    let order = serde_json::from_value(json!({"modes":["steer","idle_start"]})).unwrap();
    assert!(matches!(
        side.send_ordered("r1", broca_protocol::Delivery::Queue, Some(order))
            .await,
        SendOutcome::Pending { .. }
    ));
    let status = side.wait_state("r1", "error").await;
    assert_eq!(
        status["error"]["provider_code"],
        "account_selection_refused"
    );
    assert_eq!(
        status["error"]["detail"]["routing_detail"],
        json!({"reason":"concurrency_full", "reset_at_ms":RESET})
    );
    assert_eq!(side.executor.provider.calls.load(Ordering::SeqCst), 0);
    side.stop().await;
}

#[tokio::test]
async fn account_limit_armed_store_actor_does_not_idle_close() {
    let side = Side::new(true).await;
    side.paused().await;
    assert!(side
        .registry
        .idle_holds(&side.key)
        .contains(&"account_limit_pause"));
    tokio::time::pause();
    tokio::time::advance(IDLE * 2).await;
    tokio::task::yield_now().await;
    assert_eq!(side.registry.slot_state(&side.key), Some("open"));
    assert_eq!(side.executor.provider.calls.load(Ordering::SeqCst), 1);
    tokio::time::resume();
    side.stop().await;
}

/// The closed chat of `side` with its parts, for a test that drives its actor by hand.
async fn stored(
    side: &Side,
) -> (
    Session<broca_session_store::backend::LocalBackend>,
    SharedParts,
) {
    use broca_session_store::backend::{LocalBackend, SessionAddr};
    let runtime = side.registry.store_runtime().unwrap();
    let class = runtime.class_of(&side.key).unwrap().unwrap();
    let session = Session::load(
        LocalBackend::for_state_root(class.store_root(&side.dir), &side.dir),
        SessionAddr(broca_core::session_addr(&side.key)),
        &crate::store_open::triple(&side.key),
        runtime.deployment(),
    )
    .await
    .unwrap();
    (session, runtime.parts_for(class, Cipher::None).clone())
}

/// What a paused turn names can't be read for a moment, at the time its limit opens again or when the
/// timer for that time is set. The turn is looked at again and goes on without anybody opening the
/// chat, but only once its pause was read: the time that was noted before isn't enough.
#[tokio::test]
async fn an_account_pause_that_cannot_be_read_for_a_moment_is_looked_at_again() {
    for at_wake in [true, false] {
        let side = Side::new(true).await;
        side.paused().await;
        side.stop().await;
        let (session, parts) = stored(&side).await;
        let (parts, failing) = Interrupted::over(parts);
        let mut actor = super::super::StoreActor::new(
            side.key.clone(),
            session,
            side.executor.clone(),
            Box::new(parts),
        )
        .with_retention_clock(side.executor.provider.clock.clone());
        let noted = actor.current_account_limit().await.unwrap().unwrap();
        side.set_time(RESET);
        failing.store(true, Ordering::SeqCst);
        if at_wake {
            let error = actor.wake_account_limit(noted).await.unwrap_err();
            assert!(error.contains("too many open files"), "{error}");
        } else {
            actor.arm_account_limit().await;
        }
        assert!(actor.run.is_none());
        let again = actor.account_limit_timer.clone();
        let again = again.expect("the pause is read again later");
        assert!(again.resume_not_before_ms > RESET, "not at once");

        failing.store(false, Ordering::SeqCst);
        side.set_time(again.resume_not_before_ms);
        actor.wake_account_limit(again).await.unwrap();
        assert!(actor.run.is_none(), "an unread pause wakes nothing");
        let read = actor.account_limit_timer.clone().unwrap();
        assert_eq!(read.resume_not_before_ms, RESET);
        actor.wake_account_limit(read).await.unwrap();
        side.executor.provider.release_success.notify_one();
        actor.run_current_to_end().await;
        let run = actor.session.operations.run.as_ref().unwrap();
        assert_eq!(
            run.finished,
            Some(broca_protocol::RunFinishReason::Completed),
            "at the wake: {at_wake}"
        );
    }
}

#[tokio::test]
async fn account_limit_timer_requires_the_durable_source_evidence() {
    use broca_session_store::record::Record;
    let side = Side::new(true).await;
    side.paused().await;
    side.stop().await;
    let (session, parts) = stored(&side).await;
    let records = session.records_from(0).await.unwrap();
    let pause = records
        .iter()
        .find_map(|(_, record)| match record {
            Record::Pause(pause) => Some(pause.clone()),
            _ => None,
        })
        .unwrap();
    let attempt = records
        .into_iter()
        .find_map(|(_, record)| match record {
            Record::Attempt(attempt) => Some(attempt),
            _ => None,
        })
        .unwrap();
    let mut actor = super::super::StoreActor::new(
        side.key.clone(),
        session,
        side.executor.clone(),
        Box::new(parts),
    )
    .with_retention_clock(side.executor.provider.clock.clone());
    let original = actor.current_account_limit().await.unwrap().unwrap();
    side.set_time(RESET - 1);
    actor.wake_account_limit(original.clone()).await.unwrap();
    assert!(actor.run.is_none());
    assert!(actor.account_limit_timer.is_some());
    let not_ready = LineageRegistry::new(Arc::new(crate::opener::DefaultOpener::new(
        Arc::new(FileLeaseStore::new(side.dir.join("leases"))),
        side.executor.clone(),
        std::sync::Arc::new(crate::store_open::StoreSlot::awaiting_key(
            std::path::Path::new("/nonexistent-broca-test-store"),
            1,
        )),
    )));
    assert!(!not_ready.handle().restart_resume_ready());
    actor.registry = Some(not_ready.handle());
    side.set_time(RESET);
    actor.wake_account_limit(original.clone()).await.unwrap();
    assert!(actor.run.is_none());
    assert!(actor.account_limit_timer.is_some());
    actor.registry = None;
    // Each changed field denies authorization independently, even though the run stays paused.
    for field in [
        "credential_id",
        "failed_attempt_seq",
        "failed_step",
        "attempt",
        "request_body_len",
        "request_body_sha256",
        "attempt_id",
    ] {
        let mut changed = pause.clone();
        let mut evidence = changed.account_limit.as_ref().unwrap().parse();
        evidence[field] = match field {
            "credential_id" => json!("other"),
            "request_body_sha256" => json!("1".repeat(64)),
            "attempt_id" => json!(broca_core::attempt_id::mint_attempt_id().unwrap().as_str()),
            _ => json!(999999),
        };
        changed.account_limit = Some(evidence.into());
        actor.append_own(Record::Pause(changed)).await.unwrap();
        assert!(actor.current_account_limit().await.is_err(), "{field}");
    }
    let mut missing = pause.clone();
    missing.account_limit = None;
    actor.append_own(Record::Pause(missing)).await.unwrap();
    assert!(actor
        .current_account_limit()
        .await
        .unwrap_err()
        .to_string()
        .contains("no recovery evidence"));
    let mut permanent = pause.clone();
    let mut error = permanent.error.as_ref().unwrap().parse();
    error["class"] = json!("permanent");
    permanent.error = Some(error.into());
    actor.append_own(Record::Pause(permanent)).await.unwrap();
    assert!(actor
        .current_account_limit()
        .await
        .unwrap_err()
        .to_string()
        .contains("transient source error"));
    let mut unclassified = attempt;
    unclassified.billing = None;
    let seq = actor.session.next_seq();
    actor
        .append_own(Record::Attempt(unclassified))
        .await
        .unwrap();
    let mut unnamed = pause.clone();
    let mut limit = unnamed.account_limit.as_ref().unwrap().parse();
    limit["failed_attempt_seq"] = json!(seq);
    unnamed.account_limit = Some(limit.into());
    actor.append_own(Record::Pause(unnamed)).await.unwrap();
    assert!(actor
        .current_account_limit()
        .await
        .unwrap_err()
        .to_string()
        .contains("source-classified failed attempt"));
    actor.append_own(Record::Pause(pause)).await.unwrap();
    side.set_time(RESET);
    // A stale hint cannot authorize a different pause sequence, even after its reset.
    actor.wake_account_limit(original).await.unwrap();
    assert!(actor.run.is_none());
    assert!(actor.account_limit_timer.is_some());
    actor
        .append_own(Record::CancelRequest(
            broca_session_store::record::CancelRequest {
                run_id: "r1".into(),
                at: broca_session_store::record::CancelPoint::Now,
                reason: None,
            },
        ))
        .await
        .unwrap();
    assert!(actor.current_account_limit().await.unwrap().is_none());
}

fn normalized_pause(pause: Option<Value>) -> Option<Value> {
    pause.map(|mut pause| {
        // Sequence numbers belong to each storage's record stream; attempts get fresh identities.
        let object = pause.as_object_mut().unwrap();
        object.remove("failed_attempt_seq");
        object.remove("attempt_id");
        pause
    })
}

#[tokio::test]
async fn account_limit_timer_waits_then_resumes_the_same_run_alike() {
    let side = Side::new(true).await;
    side.paused().await;
    side.set_time(RESET - 1);
    side.idle().await;
    assert_eq!(side.executor.provider.calls.load(Ordering::SeqCst), 1);
    assert!(side
        .registry
        .idle_holds(&side.key)
        .contains(&"account_limit_pause"));
    assert!(matches!(
        side.send("r1", broca_protocol::Delivery::Queue).await,
        SendOutcome::Paused { .. }
    ));
    assert_eq!(side.executor.provider.calls.load(Ordering::SeqCst), 1);
    side.set_time(RESET);
    side.calls(2).await;
    assert_eq!(side.state("r1").await["state"], "active");
    let requests = side.executor.requests.lock().unwrap().clone();
    assert_eq!(requests.len(), 2);
    broca_test_support::pin!(
        "the timer restores the run id and recorded policies",
        requests[1]
    );
    assert_eq!(
        requests[1], requests[0],
        "the timer restores the run id and recorded policies"
    );
    let sent = side.executor.provider.sent.lock().unwrap().clone();
    broca_test_support::pin!("the frozen request is sent again", sent[1].1);
    assert_eq!(sent[1], sent[0], "the frozen request is sent again");
    side.executor.provider.release_success.notify_one();
    side.wait_state("r1", "completed").await;
    side.idle().await;
    side.stop().await;
    broca_test_support::pin!("alike", side.records().await);
}

#[tokio::test]
async fn account_limit_timer_replays_before_placing_pending_input() {
    use broca_protocol::Delivery;

    const STEER: &str = "steered while the refused request was in flight";
    const ORDERED: &str = "ordered while the refused request was in flight";
    let side = Side::new(true).await;
    assert!(matches!(
        side.send("r1", Delivery::Queue).await,
        SendOutcome::Active { .. }
    ));
    side.calls(1).await;
    let steer = side.send_text("steer", STEER, Delivery::Steer, None).await;
    assert!(matches!(steer, SendOutcome::Active { run_id, .. } if run_id.0 == "r1"));
    let order = serde_json::from_value(json!({"modes":["steer"]})).unwrap();
    assert!(matches!(
        side.send_text("ordered", ORDERED, Delivery::Queue, Some(order))
            .await,
        SendOutcome::Pending { .. }
    ));
    // Let the refusal arrive only after both sends have been acknowledged.
    side.executor.provider.release_limit.notify_one();
    let paused = side.wait_state("r1", "paused").await;
    assert_eq!(paused["reason"], "account_limit");
    side.idle().await;
    let pending_while_paused = side.undelivered_steers("r1").await;

    side.set_time(RESET);
    let woke = broca_test_support::wait_until("account replay sent or run interrupted", || async {
        let status = side.state("r1").await;
        if status["state"] == "interrupted"
            || (status["state"] == "active"
                && side.executor.provider.calls.load(Ordering::SeqCst) >= 2)
        {
            Ok(status)
        } else {
            Err(status.to_string())
        }
    })
    .await;
    assert_eq!(
        woke["state"], "active",
        "wake must replay the refused request: {woke}"
    );
    {
        let sent = side.executor.provider.sent.lock().unwrap();
        assert_eq!(sent.len(), 2);
        assert_eq!(sent[0].0, StepId(1));
        assert_eq!(sent[1], sent[0], "the same step sends identical bytes");
    }
    assert_eq!(pending_while_paused, ["steer"]);
    assert_eq!(side.undelivered_steers("r1").await, ["steer"]);

    // A final answer must still allow the pending steer to elicit another model step.
    side.executor.provider.release_success.notify_one();
    side.calls(3).await;
    {
        let sent = side.executor.provider.sent.lock().unwrap();
        let (step, request) = &sent[2];
        assert_eq!(*step, StepId(2));
        let request: Value = serde_json::from_slice(request).unwrap();
        let texts: Vec<_> = request["prompt"]
            .as_array()
            .unwrap()
            .iter()
            .flat_map(|message| message["content"].as_array().unwrap())
            .filter_map(|block| block["text"].as_str())
            .collect();
        assert_eq!(texts, ["hello", "done", STEER, ORDERED]);
    }
    assert!(side.undelivered_steers("r1").await.is_empty());
    side.executor.provider.release_success.notify_one();
    let completed = side.wait_state("r1", "completed").await;
    assert_eq!(completed["undelivered_steers"], json!([]));
    side.stop().await;
}

#[tokio::test]
async fn account_limit_terminal_status_lists_steers_no_step_delivered() {
    use broca_protocol::{Delivery, RunFinishReason};
    use broca_session_store::{
        backend::{LocalBackend, SessionAddr},
        record::{Record, RunEnd},
    };

    for place_on_cancel in [true, false] {
        let side = Side::new(true).await;
        assert!(matches!(
            side.send("r1", Delivery::Queue).await,
            SendOutcome::Active { .. }
        ));
        side.calls(1).await;
        assert!(matches!(
            side.send_text("steer", "a pending steer", Delivery::Steer, None).await,
            SendOutcome::Active { run_id, .. } if run_id.0 == "r1"
        ));
        side.release_limit_and_park().await;
        if place_on_cancel {
            assert_eq!(
                side.registry
                    .route_cancel(&side.key, RunId("r1".into()))
                    .await
                    .unwrap(),
                crate::actor::CancelOutcome::Ack
            );
            // Cancelling places the steer's copy with the run's end, so no step showed it to
            // the model: it is still undelivered.
            let cancelled = side.wait_state("r1", "cancelled").await;
            assert_eq!(cancelled["undelivered_steers"], json!(["steer"]));
            side.stop().await;
        } else {
            // Normal cancellation writes the steer copy with the end. Write an end without any
            // placement to verify what the public status reports for such a log.
            side.stop().await;
            let runtime = side.registry.store_runtime().unwrap();
            let class = runtime.class_of(&side.key).unwrap().unwrap();
            let mut session = Session::load(
                LocalBackend::new(class.store_root(&side.dir)),
                SessionAddr(broca_core::session_addr(&side.key)),
                &crate::store_open::triple(&side.key),
                runtime.deployment(),
            )
            .await
            .unwrap();
            session
                .append(
                    &[Record::RunEnd(RunEnd {
                        run_id: "r1".into(),
                        reason: RunFinishReason::Cancelled,
                        usage: None,
                        ts_ms: None,
                        retries_used: 0,
                        interrupt_reason: None,
                        error: None,
                    })],
                    true,
                )
                .await
                .unwrap();
            let parts = runtime.parts_for(class, session.head().cipher());
            let facts = crate::store_status::run_facts(&session, parts, "r1", false, None)
                .await
                .unwrap();
            let cancelled = crate::store_status::status_response(facts, "r1", None).unwrap();
            let cancelled = serde_json::to_value(cancelled).unwrap();
            assert_eq!(cancelled["state"], "cancelled");
            assert_eq!(cancelled["undelivered_steers"], json!(["steer"]));
        }
    }
}

#[tokio::test]
async fn account_limit_timer_rebuilds_when_the_actor_reopens_alike() {
    let side = Side::new(true).await;
    side.paused().await;
    side.stop().await;
    let reopened = Side::open(side.dir.clone(), side.key.clone(), true, 1).await;
    reopened.registry.actor_for(&reopened.key).await.unwrap();
    reopened.idle().await;
    reopened.set_time(RESET - 1);
    reopened.idle().await;
    assert_eq!(reopened.executor.provider.calls.load(Ordering::SeqCst), 1);
    reopened.set_time(RESET);
    reopened.calls(2).await;
    reopened.executor.provider.release_success.notify_one();
    reopened.wait_state("r1", "completed").await;
    reopened.idle().await;
    reopened.stop().await;
    broca_test_support::pin!("alike", reopened.records().await);
}

#[tokio::test]
async fn account_limit_cancel_disarms_the_timer_alike() {
    let side = Side::new(true).await;
    side.paused().await;
    assert_eq!(
        side.registry
            .route_cancel(&side.key, RunId("r1".into()))
            .await
            .unwrap(),
        crate::actor::CancelOutcome::Ack
    );
    side.wait_state("r1", "cancelled").await;
    side.idle().await;
    side.set_time(RESET);
    side.idle().await;
    assert_eq!(side.executor.provider.calls.load(Ordering::SeqCst), 1);
    assert!(!side
        .registry
        .idle_holds(&side.key)
        .contains(&"account_limit_pause"));
    side.stop().await;
    broca_test_support::pin!("alike", side.records().await);
}

#[tokio::test]
async fn account_limit_refused_resume_seals_and_drains_alike() {
    let side = Side::new(true).await;
    assert!(matches!(
        side.send("r1", broca_protocol::Delivery::Queue).await,
        SendOutcome::Active { .. }
    ));
    side.calls(1).await;
    let queued = side.send("r2", broca_protocol::Delivery::Queue).await;
    let SendOutcome::Pending { submission_id, .. } = queued else {
        panic!("{queued:?}");
    };
    side.executor.provider.release_limit.notify_one();
    side.wait_state("r1", "paused").await;
    side.idle().await;
    let (sink, mut deliveries) = mpsc::channel(4096);
    assert_eq!(
        side.registry
            .route_subscribe(&side.key, crate::fanout::FromCursor::Start, sink)
            .await
            .unwrap(),
        crate::actor::SubscribeOutcome::Attached
    );
    side.executor.refuse.store(true, Ordering::SeqCst);
    side.set_time(RESET);
    let state = side.wait_state("r1", "interrupted").await;
    assert_eq!(state["error"]["class"], "permanent");
    assert_eq!(
        state["error"]["provider_code"],
        "account_limit_resume_refused"
    );
    assert_eq!(state["reason"], "runner_crash");
    let result = serde_json::to_value(
        side.registry
            .run_result(&side.key, RunId("r1".into()))
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(result["reason"], "runner_crash");
    let reads = (without_error_message(state), without_error_message(result));
    let terminal = broca_test_support::wait_until("refused resume control terminal", || {
        let mut found = None;
        while let Ok(delivery) = deliveries.try_recv() {
            if let crate::fanout::Delivery::Control(event) = delivery {
                if matches!(&event.1, Some(broca_protocol::caller::ControlUnit::RunFinished { run_id: Some(id), .. }) if id.0 == "r1") {
                    found = Some(without_error_message(serde_json::to_value(&event.1).unwrap()));
                    break;
                }
            }
        }
        async move { found.ok_or_else(|| "no terminal delivered".to_owned()) }
    }).await;
    side.calls(2).await;
    let next = crate::actor::run_id_of_queued(&submission_id);
    assert_eq!(side.state(&next.0).await["state"], "active");
    side.executor.provider.release_success.notify_one();
    side.wait_state(&next.0, "completed").await;
    side.idle().await;
    side.stop().await;
    let records = side.records().await;
    // Pin the end and caller reads, not a resume record for work that never resumed.
    let history: Vec<_> = records
        .into_iter()
        .filter(|record| record[0] != "resume")
        .map(|mut record| {
            if record[1] == next.0 {
                record[1] = json!("queued");
            }
            record
        })
        .collect();
    broca_test_support::pin!("alike", history);
    broca_test_support::pin!("alike", reads);
    broca_test_support::pin!("alike", terminal);
}

impl Side {
    /// Waits until the refusal set with `refuse_transient` met a wake and the actor is idle again.
    async fn refused_once(&self) {
        broca_test_support::wait_until("the wake was refused", || async {
            if self.executor.refuse_transient.load(Ordering::SeqCst) {
                Err("no wake came yet".to_owned())
            } else {
                Ok(())
            }
        })
        .await;
        self.idle().await;
    }

    /// Moves the clock to `now` and refuses the wake that comes then. The run stays paused.
    async fn refused_at(&self, now: u64) {
        self.executor.refuse_transient.store(true, Ordering::SeqCst);
        self.set_time(now);
        self.refused_once().await;
        assert_eq!(self.state("r1").await["state"], "paused");
        assert_eq!(self.executor.provider.calls.load(Ordering::SeqCst), 1);
    }

    /// Moves the clock to `now` and lets the wake that comes then go on to the run's end.
    async fn resumes_at(&self, now: u64) {
        self.set_time(now);
        self.calls(2).await;
        self.executor.provider.release_success.notify_one();
        self.wait_state("r1", "completed").await;
        self.idle().await;
    }
}

/// A computer that slept past the wake asks before its network is back, and the vault can't renew
/// the sign-in yet. The run stays paused and goes on a moment later.
#[tokio::test]
async fn account_limit_resume_refused_for_the_moment_is_tried_again() {
    let side = Side::new(true).await;
    side.paused().await;
    side.refused_at(RESET).await;
    side.resumes_at(RESET + 2_000).await;
    side.stop().await;
}

/// The computer wakes for a moment, its wake is refused, and it sleeps on for hours. The vault had
/// no time to come back meanwhile, so another refusal in the morning doesn't end the run.
#[tokio::test]
async fn account_limit_wake_is_still_tried_after_a_night_asleep() {
    let side = Side::new(true).await;
    side.paused().await;
    side.refused_at(RESET).await;
    let morning = RESET + 8 * 60 * 60_000;
    side.refused_at(morning).await;
    side.resumes_at(morning + 4_000).await;
    side.stop().await;
}

/// Without a network the vault can't renew the sign-in, however long the computer is awake.
#[tokio::test]
async fn account_limit_wake_is_still_tried_after_ten_minutes_without_a_network() {
    let side = Side::new(true).await;
    side.paused().await;
    side.executor.network.store(false, Ordering::SeqCst);
    let mut now = RESET;
    side.refused_at(now).await;
    for delay in [2, 4, 8, 16, 32].into_iter().chain([60; 11]) {
        now += delay * 1_000;
        side.refused_at(now).await;
    }
    side.executor.network.store(true, Ordering::SeqCst);
    side.resumes_at(now + 60_000).await;
    side.stop().await;
}

/// The folders under `folder` that register the chats to recover.
fn recovery_registers(folder: &std::path::Path) -> Vec<std::path::PathBuf> {
    let mut found = Vec::new();
    for entry in std::fs::read_dir(folder).unwrap() {
        let path = entry.unwrap().path();
        if path.ends_with("recovery-candidates") {
            found.push(path);
        } else if path.is_dir() {
            found.extend(recovery_registers(&path));
        }
    }
    found
}

/// The limit opens again while the register of chats to recover can't be written. The turn stays
/// paused and is tried again, so it goes on without anybody opening the chat.
#[tokio::test]
async fn account_limit_wake_is_tried_again_when_the_recovery_register_fails() {
    let first = Side::new(true).await;
    first.paused().await;
    first.stop().await;
    // Only the first run or resume of an actor registers its chat.
    let side = Side::open(first.dir.clone(), first.key.clone(), true, 1).await;
    side.registry.actor_for(&side.key).await.unwrap();
    side.idle().await;
    let registers = recovery_registers(&side.dir);
    assert!(!registers.is_empty());
    for register in &registers {
        std::fs::remove_dir_all(register).unwrap();
    }
    let refused = broca_test_support::LogCapture::observe(|event| {
        event.message() == "run refused before its preparation finished"
    });
    side.set_time(RESET);
    broca_test_support::wait_until("the wake is refused", || {
        let refused = !refused.events().is_empty();
        std::future::ready(refused.then_some(()).ok_or("no wake came yet".to_owned()))
    })
    .await;
    side.idle().await;
    assert_eq!(side.state("r1").await["state"], "paused");

    for register in &registers {
        std::fs::create_dir_all(register).unwrap();
    }
    side.resumes_at(RESET + 2_000).await;
    side.stop().await;
}

/// A dependency that stays unavailable ends the run after ten minutes of tries, with that
/// failure's own transient class, not as a permanent fault.
#[tokio::test]
async fn account_limit_resume_refused_transiently_keeps_the_transient_class() {
    let side = Side::new(true).await;
    side.paused().await;
    let mut now = RESET;
    side.refused_at(now).await;
    for delay in [2, 4, 8, 16, 32].into_iter().chain([60; 8]) {
        now += delay * 1_000;
        side.refused_at(now).await;
    }
    side.executor.refuse_transient.store(true, Ordering::SeqCst);
    side.set_time(now + 60_000);
    let state = side.wait_state("r1", "interrupted").await;
    assert_eq!(state["error"]["class"], "transient", "{state}");
    assert_eq!(
        state["error"]["provider_code"],
        "account_limit_resume_refused"
    );
    side.idle().await;
    side.stop().await;
}

#[tokio::test]
async fn account_limit_interrupt_disarms_the_store_timer_and_drains() {
    let side = Side::new(true).await;
    side.paused().await;
    let answer = side.send("r2", broca_protocol::Delivery::Interrupt).await;
    let SendOutcome::Pending { submission_id, .. } = answer else {
        panic!("{answer:?}");
    };
    side.wait_state("r1", "cancelled").await;
    side.calls(2).await;
    let next = crate::actor::run_id_of_queued(&submission_id);
    assert_eq!(side.state(&next.0).await["state"], "active");
    assert!(!side
        .registry
        .idle_holds(&side.key)
        .contains(&"account_limit_pause"));
    side.set_time(RESET);
    side.executor.provider.release_success.notify_one();
    side.wait_state(&next.0, "completed").await;
    side.idle().await;
    assert_eq!(side.executor.provider.calls.load(Ordering::SeqCst), 2);
    side.stop().await;
}

fn without_error_message(mut value: Value) -> Value {
    fn normalize(value: &mut Value) {
        match value {
            Value::Object(object) => {
                object.remove("awaits");
                // Each actor describes its own failed admission, but retains the same typed error.
                if object.contains_key("class") {
                    object.remove("message");
                }
                for value in object.values_mut() {
                    normalize(value);
                }
            }
            Value::Array(values) => values.iter_mut().for_each(normalize),
            _ => {}
        }
    }
    normalize(&mut value);
    value
}

impl Executor {
    fn sign_in_error(&self) -> Option<broca_protocol::ProviderError> {
        self.signed_out.load(Ordering::SeqCst).then(|| {
            serde_json::from_value(
                json!({"class":"auth", "message":"Sign in again", "provider_code":"needs_reauth"}),
            )
            .unwrap()
        })
    }
}

#[tokio::test]
async fn account_limit_wake_pauses_for_sign_in_alike() {
    let side = Side::new(true).await;
    side.paused().await;
    side.executor.signed_out.store(true, Ordering::SeqCst);
    side.set_time(RESET);
    broca_test_support::wait_until("account wake needs sign-in", || async {
        let status = side.state("r1").await;
        if status["reason"] == "auth_required" {
            Ok(())
        } else {
            Err(format!("{status}"))
        }
    })
    .await;
    side.idle().await;
    assert_eq!(side.executor.provider.calls.load(Ordering::SeqCst), 1);
    assert!(!side
        .registry
        .idle_holds(&side.key)
        .contains(&"account_limit_pause"));
    side.executor.signed_out.store(false, Ordering::SeqCst);
    assert!(matches!(
        side.send("r1", broca_protocol::Delivery::Queue).await,
        SendOutcome::Active { .. }
    ));
    side.calls(2).await;
    let sent = side.executor.provider.sent.lock().unwrap().clone();
    broca_test_support::pin!("alike", sent[1].1);
    assert_eq!(sent[1], sent[0]);
    side.executor.provider.release_success.notify_one();
    side.wait_state("r1", "completed").await;
    side.idle().await;
    side.stop().await;
    broca_test_support::pin!("alike", side.records().await);
}

#[tokio::test]
async fn account_limit_pause_uses_bound_session_evidence_on_both_storages() {
    let side = Side::new(true).await;
    side.executor
        .provider
        .require_bind
        .store(true, Ordering::SeqCst);
    assert!(matches!(
        side.send("r1", broca_protocol::Delivery::Queue).await,
        SendOutcome::Active { .. }
    ));
    side.executor.provider.release_limit.notify_one();
    let state = broca_test_support::wait_until("account limit outcome", || async {
        let state = side.state("r1").await;
        if state["state"] == "active" {
            Err("run is still active".to_owned())
        } else {
            Ok(state)
        }
    })
    .await;
    assert_eq!(state["state"], "paused", "{state}");
    assert_eq!(state["reason"], "account_limit");
    assert_eq!(state["resume_not_before_ms"], RESET);
    let pause = (
        state["reason"].clone(),
        state["resume_not_before_ms"].clone(),
    );
    side.stop().await;
    broca_test_support::pin!("alike", pause);
}

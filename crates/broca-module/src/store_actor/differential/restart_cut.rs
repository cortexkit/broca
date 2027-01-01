//! A restart that cuts a run in the middle of a model step: the run pauses for the restart and,
//! once broca runs again, sends that step again from its start, rendered from the records as the
//! cut attempt was, so its request bytes (and the provider's prompt cache) are the same. Runs go
//! through the module's real registry, its short drain and its boot recovery, whatever restart
//! policy their send named.

use super::*;
use crate::executor::{StoreRunEnd, StoreRunJob};
use crate::serve::ServeHandler;
use broca_protocol::content::Role;
use broca_protocol::{DisplayEvent, MessageId, ToolCallId};
use broca_session_store::keys::{Cipher, DeploymentKey};
use broca_session_store::record::Record;
use serde_json::Value;
use std::sync::atomic::Ordering;

/// A scripted provider whose first `cuts` calls stream `partial` and then never finish, as a
/// reply does when broca stops while it streams. Every call keeps the digest of the request bytes
/// it renders, as a transport records the body it sends. What a cut call does when its step's
/// shutdown seal trips is [`OnSeal`].
#[derive(Clone)]
struct Cutting {
    inner: broca_core::provider::StubProvider,
    cuts: Arc<std::sync::Mutex<usize>>,
    first_cut_step: u64,
    partial: Vec<NormalizedEvent>,
    sent: Arc<std::sync::Mutex<Vec<String>>>,
    /// Notified once a cut call has streamed its `partial` and hangs.
    hung: Arc<Notify>,
    on_seal: OnSeal,
    handed_over_usage: Option<broca_protocol::Usage>,
    /// The ordinal each call's first attempt is recorded with (`StepRuntime::first_attempt`).
    first_attempts: Arc<std::sync::Mutex<Vec<u32>>>,
    /// Whether each call may wait for as long as there is no network.
    waits_out_outages: Arc<std::sync::Mutex<Vec<bool>>>,
    sent_at_ms: u64,
    render_config: Option<Value>,
    resume_gates: Vec<Arc<independent::ResumeGate>>,
}

/// What a cut call does with its step's shutdown seal.
#[derive(Clone, Copy, PartialEq, Eq)]
enum OnSeal {
    /// Nothing: the call never registers its attempt, as an in-process provider.
    Ignores,
    /// As the provider transport does: the call registers its attempt with the seal, and when
    /// the seal trips it hands over the attempt's record (outcome `sealed_in_flight`) and goes
    /// quiet. A caller's cancel instead ends the attempt `cancelled` on the stream.
    HandsOver,
    /// The call registers its attempt and then never answers the seal, as a transport stuck
    /// past the actor's wait.
    NeverHandsOver,
    /// The call's one attempt couldn't connect, and it waits for a network with nothing sent.
    WaitsForNetwork,
}

impl Cutting {
    fn new(cuts: usize, partial: Vec<NormalizedEvent>, steps: Vec<Vec<NormalizedEvent>>) -> Self {
        Self {
            inner: broca_core::provider::StubProvider::new(steps),
            cuts: Arc::new(std::sync::Mutex::new(cuts)),
            first_cut_step: 1,
            partial,
            sent: Arc::default(),
            hung: Arc::default(),
            on_seal: OnSeal::Ignores,
            handed_over_usage: None,
            first_attempts: Arc::default(),
            waits_out_outages: Arc::default(),
            sent_at_ms: 1_000,
            render_config: None,
            resume_gates: Vec::new(),
        }
    }

    fn on_seal(mut self, on_seal: OnSeal) -> Self {
        self.on_seal = on_seal;
        self
    }

    fn sent(&self) -> Vec<String> {
        self.sent.lock().unwrap().clone()
    }

    /// Waits until a call has been cut off mid-way, failing by name if none is.
    async fn hung(&self) {
        tokio::time::timeout(Duration::from_secs(30), self.hung.notified())
            .await
            .expect("a model call is sent and cut off mid-way");
    }
    /// One call: a cut call streams `partial` and hangs, any other answers from the script.
    fn call(
        &self,
        step_id: broca_protocol::StepId,
        opts: &broca_protocol::request::CallOptions,
        seal: Option<broca_core::ShutdownSeal>,
        cancel: tokio_util::sync::CancellationToken,
    ) -> Option<mpsc::Receiver<NormalizedEvent>> {
        let body = broca_core::provider::Provider::render_request(self, opts);
        let digest = broca_core::render::request_digest_hex(&body);
        self.sent.lock().unwrap().push(digest.clone());
        let cut = {
            let mut cuts = self.cuts.lock().unwrap();
            let cut = step_id.0 >= self.first_cut_step && *cuts > 0;
            *cuts -= usize::from(cut);
            cut
        };
        if !cut {
            return None;
        }
        let (tx, rx) = mpsc::channel(64);
        let partial = self.partial.clone();
        let hung = Arc::clone(&self.hung);
        let routed_model = broca_core::Provider::refusal_fallback_model(&self.inner)
            .filter(|model| opts.target_model.as_ref() == Some(model));
        let seal = seal
            .filter(|_| self.on_seal != OnSeal::Ignores)
            .map(|seal| seal.with_routed_model(routed_model));
        let hands_over = self.on_seal == OnSeal::HandsOver;
        let offline = self.on_seal == OnSeal::WaitsForNetwork;
        let sent_at_ms = self.sent_at_ms;
        let handed_over_usage = self.handed_over_usage;
        tokio::spawn(async move {
            if seal.as_ref().is_some_and(|seal| !seal.begin_attempt()) {
                tx.closed().await;
                return;
            }
            for event in partial {
                if tx.send(event).await.is_err() {
                    return;
                }
            }
            if let Some(seal) = seal.as_ref().filter(|_| offline) {
                assert!(
                    seal.waits_out_outages(),
                    "a chat's step waits for a network"
                );
                let attempt = offline_wait::unconnected_attempt(&digest);
                let finished = broca_protocol::ProviderControl::AttemptFinished { attempt };
                let _ = tx.send(NormalizedEvent::Control(finished)).await;
                seal.end_attempt();
                seal.set_waits_unsent(true);
            }
            hung.notify_one();
            if let Some(seal) = seal.filter(|_| hands_over) {
                tokio::select! {
                    () = seal.tripped() => {
                        let mut attempt = cut_attempt(&digest, "sealed_in_flight");
                        attempt.sent_at_ms = Some(sent_at_ms);
                        attempt.stopped_usage = handed_over_usage.map(|usage| Box::new(
                            broca_protocol::provider::StoppedAttemptUsage {
                                began: true,
                                usage,
                                estimated: Vec::new(),
                            },
                        ));
                        seal.hand_over(step_id, attempt);
                    }
                    () = cancel.cancelled() => {
                        let attempt = cut_attempt(&digest, "cancelled");
                        let finished = broca_protocol::ProviderControl::AttemptFinished { attempt };
                        let _ = tx.send(NormalizedEvent::Control(finished)).await;
                        seal.end_attempt();
                        return;
                    }
                }
            }
            // The reply never finishes: broca stops first.
            tx.closed().await;
        });
        Some(rx)
    }
}

#[tokio::test]
async fn startup_request_shape_warm_skips_a_run_continued_after_restart() {
    let mut provider = Cutting::new(1, Vec::new(), Vec::new()).on_seal(OnSeal::HandsOver);
    provider.sent_at_ms = crate::actor::epoch_ms();
    let original = Rig::new(provider).await;
    original.send_and_hang(request("hello")).await;
    original.stop().await;
    for ready in [true, false] {
        let reboot = original
            .restarted_unready(Cutting::new(0, Vec::new(), whole_answer()))
            .await;
        if ready {
            reboot.registry.enable_restart_resumes();
        }
        let mut sweep = reboot.registry.recover_store_crash_orphans().await.unwrap();
        assert!(sweep.failed.is_empty(), "{sweep:?}");
        if ready {
            reboot.ended().await;
            assert_eq!(reboot.provider.sent().len(), 1);
            assert!(reboot.story().await.iter().any(|entry| entry == "resumed"));
        } else {
            assert!(reboot.provider.sent().is_empty());
        }
        let capture = broca_test_support::LogCapture::new();
        let pass = capture
            .in_scope(|| reboot.registry.start_recovery_shape_warm(&mut sweep))
            .unwrap();
        tokio::time::timeout(broca_test_support::EVENT_HANG_GUARD, pass)
            .await
            .unwrap()
            .unwrap();
        let events = capture.events();
        let event = events
            .iter()
            .find(|event| event.message() == "startup request shape warm pass finished")
            .unwrap();
        assert_eq!(
            event.fields["eligible"], "0",
            "the live run supplies its shape"
        );
        assert_eq!(event.fields["chosen"], "[]");
        assert_eq!(
            event.fields["skipped_resumed"],
            if ready { "1" } else { "0" }
        );
        assert_eq!(
            event.fields["skipped_pending_routes"],
            if ready { "0" } else { "1" }
        );
        reboot.stop().await;
    }
}

/// The record a cut call's attempt leaves, ending `outcome`: it sent the request whose digest is
/// `request_sha256` and received part of a response, and no usage.
fn cut_attempt(request_sha256: &str, outcome: &str) -> broca_protocol::ModelAttempt {
    serde_json::from_value(serde_json::json!({
        "attempt": 0, "request_body_len": 512, "request_body_sha256": request_sha256,
        "http_status": 200, "response_body_len": 48,
        "response_body_sha256": broca_core::render::request_digest_hex(b"half of an ans"),
        "outcome": outcome, "ts_ms": 1_100, "sent_at_ms": 1_000,
        "first_content_at_ms": 1_050, "last_content_at_ms": 1_060,
    }))
    .unwrap()
}

#[async_trait]
impl broca_core::provider::Provider for Cutting {
    fn render_config_blob(&self) -> Value {
        self.render_config
            .clone()
            .unwrap_or_else(|| broca_core::provider::Provider::render_config_blob(&self.inner))
    }

    fn refusal_fallback_model(&self) -> Option<broca_protocol::ModelHandle> {
        self.inner.refusal_fallback_model()
    }

    fn reports_attempt_evidence(&self) -> bool {
        self.on_seal != OnSeal::Ignores
    }

    async fn step_with_runtime(
        &self,
        step_id: broca_protocol::StepId,
        opts: Arc<broca_protocol::request::CallOptions>,
        runtime: broca_core::provider::StepRuntime,
    ) -> mpsc::Receiver<NormalizedEvent> {
        self.first_attempts
            .lock()
            .unwrap()
            .push(runtime.first_attempt);
        self.waits_out_outages.lock().unwrap().push(
            runtime
                .seal
                .as_ref()
                .is_some_and(broca_core::ShutdownSeal::waits_out_outages),
        );
        match self.call(step_id, &opts, runtime.seal, runtime.cancel) {
            Some(cut) => cut,
            None => {
                // A transport numbers each try from the call's first ordinal.
                let mut events = self.inner.step(step_id, &opts).await;
                let first = runtime.first_attempt;
                let (tx, rx) = mpsc::channel(64);
                tokio::spawn(async move {
                    while let Some(mut event) = events.recv().await {
                        if let NormalizedEvent::Control(
                            broca_protocol::ProviderControl::AttemptFinished { attempt },
                        ) = &mut event
                        {
                            attempt.attempt += first;
                        }
                        if tx.send(event).await.is_err() {
                            break;
                        }
                    }
                });
                rx
            }
        }
    }

    async fn step(
        &self,
        step_id: broca_protocol::StepId,
        opts: &broca_protocol::request::CallOptions,
    ) -> mpsc::Receiver<NormalizedEvent> {
        match self.call(step_id, opts, None, Default::default()) {
            Some(cut) => cut,
            None => self.inner.step(step_id, opts).await,
        }
    }
}

/// The module's runs over a [`Cutting`] provider.
struct CutExecutor {
    provider: Cutting,
    live: Option<Box<dyn broca_core::Provider>>,
    base: super::super::tests::LoopExecutor,
}

#[async_trait]
impl RunExecutor for CutExecutor {
    async fn execute_on_store(
        &self,
        job: StoreRunJob,
        out: mpsc::Sender<OutputEvent>,
    ) -> StoreRunEnd {
        independent::ResumeGate::before_run(
            &self.provider.resume_gates,
            job.mode,
            &job.req.session,
        )
        .await;
        if let Some(provider) = &self.live {
            return self
                .base
                .execute_with_provider(job, out, provider, None)
                .await;
        }
        self.base
            .execute_with_provider(job, out, &self.provider, None)
            .await
    }
}

/// One process of the module over the state root `dir`.
struct Rig {
    dir: std::path::PathBuf,
    key: BindIdentity,
    registry: LineageRegistry,
    provider: Cutting,
    /// The usage export the module's runtime bills its runs into.
    export: Arc<broca_store::SqliteStore>,
    /// The credential selection each fresh run freezes, as account routing freezes one in
    /// production; `None` freezes none.
    auth_selection: Option<broca_records::record::AuthSelection>,
}

impl Drop for Rig {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

impl Rig {
    async fn at(
        dir: std::path::PathBuf,
        key: BindIdentity,
        provider: Cutting,
        auth_selection: Option<broca_records::record::AuthSelection>,
    ) -> Self {
        Self::at_with_provider(dir, key, provider, auth_selection, None).await
    }

    async fn at_with_provider(
        dir: std::path::PathBuf,
        key: BindIdentity,
        provider: Cutting,
        auth_selection: Option<broca_records::record::AuthSelection>,
        live: Option<Box<dyn broca_core::Provider>>,
    ) -> Self {
        Self::at_with_provider_and_events(dir, key, provider, auth_selection, live, None).await
    }

    async fn at_with_provider_and_events(
        dir: std::path::PathBuf,
        key: BindIdentity,
        provider: Cutting,
        auth_selection: Option<broca_records::record::AuthSelection>,
        live: Option<Box<dyn broca_core::Provider>>,
        events: Option<Arc<crate::step_events::StepEvents>>,
    ) -> Self {
        let mut base = executor(Vec::new(), None);
        base.auth_selection.clone_from(&auth_selection);
        let executor = CutExecutor {
            provider,
            live,
            base,
        };
        Self::at_with_executor(dir, key, executor, events, Cipher::None).await
    }

    async fn at_with_executor(
        dir: std::path::PathBuf,
        key: BindIdentity,
        executor: CutExecutor,
        events: Option<Arc<crate::step_events::StepEvents>>,
        cipher: Cipher,
    ) -> Self {
        let provider = executor.provider.clone();
        let auth_selection = executor.base.auth_selection.clone();
        let executor = Arc::new(executor);
        std::fs::create_dir_all(&dir).unwrap();
        let export = Arc::new(broca_store::SqliteStore::open(dir.join("run-index.db")).unwrap());
        let runtime = crate::store_open::StoreRuntime::open(
            &dir,
            DeploymentKey::new(1, &[7; 32]).creating(cipher),
            executor.clone(),
            IDLE,
        )
        .await
        .unwrap()
        .with_billing(crate::store_billing::StoreBilling {
            index: Arc::clone(&export) as Arc<dyn broca_core::ExportIndex>,
            // A subscription credential's spend is included in it; any other is metered.
        });
        let opener = crate::opener::DefaultOpener::new(
            Arc::new(FileLeaseStore::new(dir.join("leases"))),
            executor,
            Arc::new(crate::store_open::StoreSlot::loaded(Arc::new(runtime))),
        )
        .with_idle_ttl(IDLE);
        let opener = match events {
            Some(events) => opener.with_step_events(events),
            None => opener,
        };
        Self {
            dir,
            key,
            registry: LineageRegistry::new(Arc::new(opener)),
            provider,
            export,
            auth_selection,
        }
    }

    async fn new(provider: Cutting) -> Self {
        Self::with_selection(provider, None).await
    }

    /// [`Self::new`], whose fresh runs freeze `auth_selection`.
    async fn with_selection(
        provider: Cutting,
        auth_selection: Option<broca_records::record::AuthSelection>,
    ) -> Self {
        let dir = scratch_dir();
        let key = BindIdentity::new(dir.join("project"), "restart-cut", "s1");
        Self::at(dir, key, provider, auth_selection).await
    }

    /// Sends `request` as `r1`, keyed by the send id `k1`, as a caller does.
    async fn send(&self, request: SubmissionRequest) -> SendOutcome {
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
                    run_id: Some(RunId("r1".into())),
                    request: Box::new(request),
                    kind: RunKind::FreshOrResume,
                    key: SendKey::SendId("k1".into()),
                    skip_materialization: false,
                    delivery: broca_protocol::Delivery::Queue,
                    plan: None,
                    order: None,
                },
            )
            .await
            .unwrap()
    }

    /// Sends `request` as `r1`, under the default restart policy, and waits until its first
    /// model call is cut off mid-way.
    async fn send_and_hang(&self, request: SubmissionRequest) {
        let reply = self.send(request).await;
        assert!(matches!(reply, SendOutcome::Active { .. }), "{reply:?}");
        self.provider.hung().await;
    }

    /// A short drain: no grace for running runs, as a hand stop or a lost daemon connection
    /// leaves the module, then the shutdown seal.
    async fn stop(&self) {
        assert!(
            self.registry
                .stop_and_seal_with_budget(Duration::ZERO, Duration::from_secs(20))
                .await
        );
    }

    /// The module started again over a copy of this one's state root, as a restart finds it,
    /// with `provider`, after its boot recovery (see [`Self::recover`]).
    async fn restarted(&self, provider: Cutting) -> Self {
        let rig = self.restarted_unready(provider).await;
        rig.recover().await;
        rig
    }

    /// The boot recovery of a starting module once its routes are registered: restart resumes
    /// enabled, then the sweep of unfinished sessions.
    async fn recover(&self) {
        self.registry.enable_restart_resumes();
        self.registry.recover_store_crash_orphans().await.unwrap();
    }

    /// [`Self::restarted`] before its routes are registered: nothing is recovered yet.
    async fn restarted_unready(&self, provider: Cutting) -> Self {
        self.restart_snapshot(provider, self.auth_selection.clone(), false)
            .await
    }

    /// Copies the durable session state and, when requested, the same export stream.
    async fn restart_snapshot(
        &self,
        provider: Cutting,
        selection: Option<broca_records::record::AuthSelection>,
        copy_export: bool,
    ) -> Self {
        Self::at(
            self.snapshot_dir(copy_export),
            self.key.clone(),
            provider,
            selection,
        )
        .await
    }

    fn snapshot_dir(&self, copy_export: bool) -> std::path::PathBuf {
        fn copy(from: &std::path::Path, to: &std::path::Path) {
            if !from.exists() {
                return;
            }
            std::fs::create_dir_all(to).unwrap();
            for entry in std::fs::read_dir(from).unwrap() {
                let entry = entry.unwrap();
                let target = to.join(entry.file_name());
                if entry.file_type().unwrap().is_dir() {
                    copy(&entry.path(), &target);
                } else {
                    std::fs::copy(entry.path(), target).unwrap();
                }
            }
        }
        let dir = scratch_dir();
        for folder in [broca_records::SESSION_STORAGE_DIR, "setup"] {
            copy(&self.dir.join(folder), &dir.join(folder));
        }
        if copy_export {
            let db = broca_store::open_sqlite_writer(
                &self.dir.join("run-index.db"),
                rusqlite::OpenFlags::default(),
            )
            .unwrap();
            db.execute(
                "VACUUM INTO ?1",
                [dir.join("run-index.db").to_str().unwrap()],
            )
            .unwrap();
        }
        dir
    }

    async fn view(
        &self,
    ) -> Arc<crate::store_read::StoredView<broca_session_store::backend::LocalBackend>> {
        self.registry
            .store_runtime()
            .unwrap()
            .current_view(&self.key)
            .await
            .unwrap()
            .unwrap()
    }

    /// Waits until `r1` has an end, read from storage without a session command.
    async fn ended(&self) {
        broca_test_support::wait_until("the continued run ends", || async {
            let idle = self
                .registry
                .open_handle(&self.key)
                .is_none_or(|handle| handle.run_in_flight.load(Ordering::Acquire) == 0);
            let view = self.view().await;
            match view.operations.run.as_ref() {
                Some(run) if run.finished.is_some() && idle => Ok(()),
                other => Err(format!("{other:?}")),
            }
        })
        .await;
    }

    /// The session's records, each named by its kind and what tells it apart here.
    async fn story(&self) -> Vec<String> {
        self.view()
            .await
            .records_from(0)
            .await
            .unwrap()
            .into_iter()
            .filter_map(|(_, record)| match record {
                Record::RunStart(start) => Some(format!("start {}", start.run_id)),
                Record::StepStart(start) => Some(format!("step start {}", start.step_id)),
                Record::StepEnd(end) => Some(format!("step end {}", end.step_id)),
                Record::Attempt(attempt) => Some(format!("attempt {}", attempt.step_id)),
                Record::Pause(pause) => Some(format!("pause {:?}", pause.reason)),
                Record::Resumed(_) => Some("resumed".into()),
                Record::RunEnd(end) => Some(format!(
                    "end {:?} {}",
                    end.reason,
                    end.interrupt_reason.unwrap_or_default()
                )),
                _ => None,
            })
            .collect()
    }

    /// Every assistant message's text the session's transcript holds.
    async fn replies(&self) -> Vec<String> {
        self.view()
            .await
            .conversation
            .held_messages_of(Role::Assistant)
            .unwrap()
            .iter()
            .flat_map(|message| {
                message.content.iter().filter_map(|block| match block {
                    ContentBlock::Text { text } => Some(text.to_string()),
                    _ => None,
                })
            })
            .collect()
    }

    async fn status(&self) -> Value {
        serde_json::to_value(
            self.registry
                .run_status(&self.key, RunId("r1".into()))
                .await
                .unwrap(),
        )
        .unwrap()
    }

    async fn result(&self) -> Value {
        serde_json::to_value(
            self.registry
                .run_result(&self.key, RunId("r1".into()))
                .await
                .unwrap(),
        )
        .unwrap()
    }
}

/// What a reply streams before it is cut: part of its text and part of a tool call's arguments.
fn partial_reply() -> Vec<NormalizedEvent> {
    vec![
        NormalizedEvent::Display(DisplayEvent::TextDelta {
            mid: None,
            part: None,
            message_id: MessageId("cut".into()),
            tool_call_id: None,
            delta: "half of an ans".into(),
        }),
        NormalizedEvent::Display(DisplayEvent::ToolInputDelta {
            mid: None,
            part: None,
            tool_call_id: ToolCallId("cut-call".into()),
            tool_name: Some("read".into()),
            delta: "{\"pa".into(),
        }),
    ]
}

/// Cuts `r1`'s first step with `partial` streamed, by a short drain, and restarts the module: the
/// run must have paused for the restart, and the restarted module finishes it with `steps`.
/// Returns both modules and what a retry of `r1`'s send answered while the run was paused, before
/// the restarted module's recovery.
async fn cut_and_continue(
    partial: Vec<NormalizedEvent>,
    request: SubmissionRequest,
    steps: Vec<Vec<NormalizedEvent>>,
) -> (Rig, Rig, SendOutcome) {
    let original = Rig::new(Cutting::new(1, partial, Vec::new())).await;
    original.send_and_hang(request.clone()).await;
    original.stop().await;
    {
        let view = original.view().await;
        let run = view.operations.run.as_ref().unwrap();
        assert_eq!(run.finished, None, "{run:?}");
        assert_eq!(run.paused, Some(broca_protocol::PauseReason::Restart));
    }
    let restarted = original
        .restarted_unready(Cutting::new(0, Vec::new(), steps))
        .await;
    let retried = restarted.send(request).await;
    restarted.recover().await;
    restarted.ended().await;
    (original, restarted, retried)
}

fn whole_answer() -> Vec<Vec<NormalizedEvent>> {
    vec![super::super::tests::text_step("a1", "the whole answer")]
}

#[tokio::test]
async fn a_pending_release_deletes_the_session_after_the_resumed_run_ends() {
    use broca_core::SessionRefIndex;
    use cortexkit_role_llm_runner::session_retention::ReleaseState;
    async fn install(rig: &Rig) {
        let leases = Arc::new(FileLeaseStore::new(rig.dir.join("leases")));
        rig.registry.set_retention_service(Arc::new(
            crate::retention::RetentionService::new(&rig.dir, leases).unwrap(),
        ));
        rig.registry.complete_part_names().await;
    }
    let original = Rig::new(Cutting::new(1, Vec::new(), Vec::new())).await;
    install(&original).await;
    let address = broca_core::session_addr(&original.key);
    original
        .export
        .record_session(&address, &original.key)
        .unwrap();
    original.send_and_hang(request("hello")).await;
    let release = original
        .registry
        .route_session_release(&original.key, None, &Default::default(), None)
        .await
        .unwrap();
    assert_eq!(
        release,
        crate::actor::ReleaseOutcome::Released(ReleaseState::pending())
    );
    original.stop().await;
    assert!(original.view().await.operations.released_at_ms.is_some());

    let restarted = original
        .restart_snapshot(Cutting::new(0, Vec::new(), whole_answer()), None, true)
        .await;
    install(&restarted).await;
    let index = broca_store::SessionInventory::open(restarted.dir.join("run-index.db")).unwrap();
    assert!(index.identity_at(&address).unwrap().is_some());
    restarted.recover().await;
    let runtime = restarted.registry.store_runtime().unwrap();
    broca_test_support::wait_until("the resumed release deletes the session", || async {
        if runtime.holds(&restarted.key).unwrap() {
            Err("the chat's head remains".into())
        } else {
            Ok(())
        }
    })
    .await;
    let markers = runtime.expiry_markers(&restarted.key).unwrap();
    assert_eq!(markers.len(), 1);
    assert_eq!(markers[0].policy_deleted, Some(true));
    assert!(index.identity_at(&address).unwrap().is_some());
    assert_eq!(
        restarted.provider.sent().len(),
        1,
        "the resumed run finished its step"
    );
    restarted.stop().await;
}

/// A run stopped by a short drain while its model request awaits a response pauses for the
/// restart, though its send named no restart policy, and afterwards sends the same request bytes
/// again and completes. Its readers count the step once. A retry of its send while it is paused
/// is answered with the pause.
#[tokio::test]
async fn a_short_drain_while_a_request_awaits_its_response_resends_the_step_after_the_restart() {
    let (original, restarted, retried) =
        cut_and_continue(Vec::new(), request("hello"), whole_answer()).await;
    eprintln!("a retry of the paused run's send answered {retried:?}");
    assert_eq!(
        retried,
        SendOutcome::Paused {
            run_id: RunId("r1".into()),
            reason: broca_protocol::PauseReason::Restart,
            delivered: Some(crate::store_actor::turn_receipt(&RunId("r1".into()))),
        }
    );
    let cut = original.provider.sent();
    assert_eq!(cut.len(), 1, "the cut request");
    assert_eq!(
        restarted.provider.sent(),
        cut,
        "the step is sent again with the cut request's bytes"
    );
    assert_eq!(
        restarted.story().await,
        [
            "start r1",
            "step start 1",
            "pause Restart",
            "resumed",
            "step start 1",
            "step end 1",
            "end Completed ",
        ]
    );
    let status = restarted.status().await;
    assert_eq!(status["state"], "completed", "{status}");
    assert_eq!(status["usage"]["steps"], 1, "{status}");
    let result = restarted.result().await;
    assert_eq!(
        result["final_message"]["text"], "the whole answer",
        "{result}"
    );
    restarted.stop().await;
}

/// A reply cut while it streamed text and a tool call's arguments is dropped: the transcript
/// holds only the reply the restarted module received for the step sent again.
#[tokio::test]
async fn a_reply_cut_mid_stream_is_dropped_and_only_the_resent_reply_is_kept() {
    let (original, restarted, _) =
        cut_and_continue(partial_reply(), request("hello"), whole_answer()).await;
    assert_eq!(restarted.provider.sent(), original.provider.sent());
    assert_eq!(restarted.replies().await, ["the whole answer"]);
    let status = restarted.status().await;
    assert_eq!(status["state"], "completed", "{status}");
    restarted.stop().await;
}

/// A crash mid model step leaves the run running in the log: the next process's recovery pauses
/// it for the restart and sends the step again, instead of sealing it interrupted.
#[tokio::test]
async fn a_run_a_crash_cut_mid_step_continues_on_recovery() {
    let original = Rig::new(Cutting::new(1, partial_reply(), Vec::new())).await;
    original.send_and_hang(request("hello")).await;
    // The crash: the state root as it lies now, while the step is still in flight.
    let restarted = original
        .restarted(Cutting::new(
            0,
            Vec::new(),
            vec![super::super::tests::text_step("a1", "the whole answer")],
        ))
        .await;
    restarted.ended().await;
    let story = restarted.story().await;
    assert_eq!(story.last().unwrap(), "end Completed ", "{story:?}");
    assert!(story.contains(&"pause Restart".to_owned()), "{story:?}");
    assert_eq!(restarted.replies().await, ["the whole answer"]);
    assert_eq!(restarted.provider.sent(), original.provider.sent());
    restarted.stop().await;
    original.stop().await;
}

/// A step cut by a restart is sent again at most twice in a row: the third cut of the same step
/// ends the run interrupted, naming the loop, without another model call.
#[tokio::test]
async fn the_third_cut_of_the_same_step_ends_the_run_interrupted() {
    let first = Rig::new(Cutting::new(1, Vec::new(), Vec::new())).await;
    first.send_and_hang(request("hello")).await;
    first.stop().await;
    let second = first
        .restarted(Cutting::new(1, Vec::new(), Vec::new()))
        .await;
    second.provider.hung().await;
    second.stop().await;
    let third = second
        .restarted(Cutting::new(1, Vec::new(), Vec::new()))
        .await;
    third.provider.hung().await;
    third.stop().await;
    let fourth = third
        .restarted(Cutting::new(0, Vec::new(), Vec::new()))
        .await;
    let status = fourth.status().await;
    assert_eq!(status["state"], "interrupted", "{status}");
    assert_eq!(status["reason"], "restart_loop", "{status}");
    assert!(fourth.provider.sent().is_empty(), "no fourth send");
    assert_eq!(
        fourth.story().await,
        [
            "start r1",
            "step start 1",
            "pause Restart",
            "resumed",
            "step start 1",
            "pause Restart",
            "resumed",
            "step start 1",
            "end Interrupted restart_loop",
        ]
    );
    fourth.stop().await;
}

/// A cut step never reached its `StepEnd`, so it doesn't count against the run's step limit:
/// under a limit of two steps, the step sent again after the restart asks for a tool, and the
/// run still takes its second step. Usage counts the two completed steps.
#[tokio::test]
async fn a_cut_step_does_not_count_against_the_step_limit() {
    let mut limited = serde_json::to_value(request("hello")).unwrap();
    limited["stop_when"] = serde_json::json!([{"type": "step_count", "n": 2}]);
    let limited: SubmissionRequest = serde_json::from_value(limited).unwrap();
    let (original, restarted, _) = cut_and_continue(
        Vec::new(),
        limited,
        vec![
            super::super::tests::read_step("a1"),
            super::super::tests::text_step("a2", "the whole answer"),
        ],
    )
    .await;
    assert_eq!(original.provider.sent().len(), 1);
    assert_eq!(restarted.provider.sent().len(), 2);
    assert_eq!(restarted.provider.sent()[0], original.provider.sent()[0]);
    let story = restarted.story().await;
    assert_eq!(
        story
            .iter()
            .filter(|record| record.starts_with("step end"))
            .collect::<Vec<_>>(),
        ["step end 1", "step end 2"],
        "{story:?}"
    );
    let status = restarted.status().await;
    assert_eq!(status["state"], "completed", "{status}");
    assert_eq!(status["usage"]["steps"], 2, "{status}");
    restarted.stop().await;
}

mod cut_attempt;
mod durable_stop;
mod harness_freeze;
mod independent;
mod interrupts;
mod offline_wait;
mod promoted;
mod samples;
mod tool_batches;

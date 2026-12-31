//! A run whose loop fails after its start, without writing an end, is ended by the store actor
//! with the error, so the session serves again in the same process: its queued sends drain, and
//! a new send starts a run.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use async_trait::async_trait;
use broca_core::provider::{Provider, StubProvider};
use broca_core::{FileLeaseStore, OutputEvent, RunError};
use broca_protocol::request::CallOptions;
use broca_protocol::{BindIdentity, NormalizedEvent, RunId};
use broca_session_loop::LoopError;
use serde_json::{json, Value};
use tokio::sync::{mpsc, Notify};

use super::tests::{copy_state_without_leases, request, text_step, Caller};
use crate::actor::{SendKey, SendOutcome};
use crate::executor::{
    RunExecutor, RunKind, StoreRunEnd, StoreRunError, StoreRunJob, StoreRunMode,
};
use crate::registry::LineageRegistry;
use crate::serve::ServeHandler as _;

/// The error the failing run's loop stops with.
const LOOP_FAILED: &str = "the run's request could not be prepared";

/// How long the session's actor stays open with no command: longer than any test here, so one
/// actor serves the whole test, as a live session's actor stays open while its caller keeps
/// subscribing. An actor opened again would recover the failed run on its own.
const IDLE: std::time::Duration = std::time::Duration::from_secs(600);

/// A scripted model, except for a run told to stall: its model call never answers.
struct Stalling {
    script: Arc<StubProvider>,
    stalls: bool,
}

#[async_trait]
impl Provider for Stalling {
    async fn step(
        &self,
        step_id: broca_protocol::StepId,
        opts: &CallOptions,
    ) -> mpsc::Receiver<NormalizedEvent> {
        if self.stalls {
            std::future::pending::<()>().await;
        }
        self.script.step(step_id, opts).await
    }
}

/// Runs each store job through the session loop (`broca_session_loop`). The next fresh run, when
/// `fails_next` is set, has its model call stall, and its loop stops with [`LOOP_FAILED`] once
/// `fail` is notified: the run's start and step are written, and no end.
/// When set for a resume, `fails_next` refuses admission instead, before the loop is called.
struct FailingExecutor {
    script: Arc<StubProvider>,
    fails_next: AtomicBool,
    temporarily_refuse_resume: AtomicBool,
    fail: Notify,
    /// When set, the next fresh run's admission is refused because routing couldn't be reached,
    /// before anything of the run is written.
    routing_unreachable_next: AtomicBool,
    close_gate: Option<Notify>,
}

#[async_trait]
impl RunExecutor for FailingExecutor {
    async fn on_session_close(&self, _: &BindIdentity) {
        if let Some(gate) = &self.close_gate {
            gate.notified().await;
        }
    }

    async fn execute_on_store(
        &self,
        job: StoreRunJob,
        out: mpsc::Sender<OutputEvent>,
    ) -> StoreRunEnd {
        let StoreRunJob {
            mut req,
            control,
            mut writer,
            mut parts,
            mode,
            ..
        } = job;
        let fails = self.fails_next.swap(false, Ordering::SeqCst);
        let provider = Stalling {
            script: Arc::clone(&self.script),
            stalls: fails,
        };
        let result = async {
            let tools = broca_core::StubToolPlane::new().with_canned_text("read", "file contents");
            let now = || broca_core::clock::epoch_millis().unwrap_or(0);
            let seams = broca_session_loop::Seams {
                ordered: None,
                steer_yields: None,
                provider: &provider,
                tools: &tools,
                bind: req.session.clone(),
                out: Some(&out),
                cancel: control.cancel.clone().unwrap_or_default(),
                stop: Default::default(),
                held: None,
                approval: &broca_core::AllowAll,
                hook_plane: control.hook_plane.clone(),
                now_ms: &now,
                session_address: None,
                compaction_plane: control.compaction_plane.as_deref(),
                compaction_session: control.compaction_session.clone(),
                compaction_changes: true,
                keep_warm: None,
                account_reports: None,
                max_same_account_wait: Default::default(),
                auth_selection: None,
                step_progress: control.step_progress.clone(),
                accepting_drain: None,
                model_call_ready: None,
                shutdown_seal: None,
                pause_for_auth_at_start: None,
                account_continue: None,
            };
            match mode {
                StoreRunMode::Fresh => {
                    if self.routing_unreachable_next.swap(false, Ordering::SeqCst) {
                        return Err(StoreRunError::Admission(RunError::RoutingUnavailable(
                            broca_core::RoutingUnavailable::unreachable(),
                        )));
                    }
                    let admission = broca_session_loop::admit::admission(
                        &mut req,
                        &control,
                        &provider,
                        broca_session_loop::writer::Writer::operations(&writer),
                        Some(1),
                    )
                    .map_err(StoreRunError::Admission)?;
                    let run =
                        broca_session_loop::run(&mut writer, parts.as_mut(), admission, &seams);
                    if fails {
                        tokio::select! {
                            finished = run => finished.map_err(StoreRunError::Loop),
                            _ = self.fail.notified() => Err(StoreRunError::Loop(
                                LoopError::Parts(LOOP_FAILED.into()),
                            )),
                        }
                    } else {
                        run.await.map_err(StoreRunError::Loop)
                    }
                }
                StoreRunMode::Seal(cause) => {
                    broca_session_loop::seal(&mut writer, parts.as_ref(), &seams, cause)
                        .await
                        .map_err(StoreRunError::Loop)
                }
                StoreRunMode::Resume
                | StoreRunMode::RecheckSignIn
                | StoreRunMode::ProbeSignIn { .. }
                | StoreRunMode::RecheckSpendLimit => {
                    if self.temporarily_refuse_resume.swap(false, Ordering::SeqCst) {
                        return Err(StoreRunError::Admission(RunError::CredentialsUnavailable));
                    }
                    if fails {
                        return Err(StoreRunError::Admission(RunError::Config(
                            "resume admission failed".into(),
                        )));
                    }
                    broca_session_loop::run::resume(&mut writer, parts.as_ref(), &seams)
                        .await
                        .map_err(StoreRunError::Loop)
                }
            }
        }
        .await;
        StoreRunEnd { parts, result }
    }
}

fn scratch_dir() -> std::path::PathBuf {
    use std::sync::atomic::AtomicU64;
    static N: AtomicU64 = AtomicU64::new(0);
    let dir = broca_test_support::scratch_root().join(format!(
        "store-loop-error-{}-{}",
        std::process::id(),
        N.fetch_add(1, Ordering::SeqCst)
    ));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

/// A module over a scratch folder whose new sessions start in the session store
/// (`broca_session_store`), run by `executor`.
struct Side {
    dir: std::path::PathBuf,
    registry: LineageRegistry,
    key: BindIdentity,
    caller: Caller,
}

impl Drop for Side {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

impl Side {
    async fn new(executor: Arc<FailingExecutor>) -> Self {
        let dir = scratch_dir();
        let key = BindIdentity::new(dir.join("project"), "store-actor", "s1");
        Self::at(dir, key, executor).await
    }

    /// A module over the state root `dir`, whose session is `key`.
    async fn at(
        dir: std::path::PathBuf,
        key: BindIdentity,
        executor: Arc<FailingExecutor>,
    ) -> Self {
        Self::closing_after(dir, key, executor, IDLE).await
    }

    /// [`Self::at`] whose session closes once it was idle for `idle`.
    async fn closing_after(
        dir: std::path::PathBuf,
        key: BindIdentity,
        executor: Arc<FailingExecutor>,
        idle: std::time::Duration,
    ) -> Self {
        let executor: Arc<dyn RunExecutor> = executor;
        let runtime = crate::store_open::StoreRuntime::open(
            &dir,
            broca_session_store::keys::DeploymentKey::new(1, &[7; 32]),
            Arc::clone(&executor),
            idle,
        )
        .await
        .unwrap();
        let registry = LineageRegistry::new(Arc::new(
            crate::opener::DefaultOpener::new(
                Arc::new(FileLeaseStore::new(dir.join("leases"))),
                executor,
                std::sync::Arc::new(crate::store_open::StoreSlot::loaded(Arc::new(runtime))),
            )
            .with_idle_ttl(idle),
        ));
        Self {
            dir,
            registry,
            key,
            caller: Caller::default(),
        }
    }

    async fn send(&self, run_id: &str, text: &str) -> SendOutcome {
        self.send_keyed(run_id, text, SendKey::Minted).await
    }

    async fn send_keyed(&self, run_id: &str, text: &str, key: SendKey) -> SendOutcome {
        self.try_send_keyed(run_id, text, key)
            .await
            .expect("the session opens")
    }

    async fn try_send_keyed(
        &self,
        run_id: &str,
        text: &str,
        key: SendKey,
    ) -> Result<SendOutcome, crate::registry::OpenError> {
        let request = self.caller.shape(run_id, &key, request(text));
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
                    run_id: Some(RunId(run_id.into())),
                    request: Box::new(request),
                    kind: RunKind::FreshOrResume,
                    key,
                    skip_materialization: false,
                    delivery: broca_protocol::Delivery::Queue,
                    plan: None,
                    order: None,
                },
            )
            .await
    }

    /// Waits until no actor serves the session. Asking for the slot opens nothing.
    async fn until_closed(&self) {
        broca_test_support::wait_until("the session closes", || async {
            match self.registry.slot_state(&self.key) {
                None => Ok(()),
                Some(state) => Err(state.to_owned()),
            }
        })
        .await;
    }

    async fn run_status(&self, run_id: &str) -> Value {
        match self
            .registry
            .run_status_reply(&self.key, RunId(run_id.into()))
            .await
        {
            Ok(reply) => serde_json::to_value(reply).unwrap(),
            Err(error) => json!({ "refused": format!("{error:?}") }),
        }
    }

    /// Waits until `run.status` says run `run_id` is in `state`.
    async fn until_state(&self, run_id: &str, state: &str) -> Value {
        broca_test_support::wait_until(&format!("run {run_id} is {state}"), || async {
            let status = self.run_status(run_id).await;
            if status["state"] == state {
                Ok(status)
            } else {
                Err(status.to_string())
            }
        })
        .await
    }
}

/// A run whose loop stops with an error after its start, writing no end, ends with that error,
/// permanent and coded `runner_error`, as `run.status` reads it. The send queued behind it then
/// drains, and a new send starts a run rather than being refused.
#[tokio::test]
async fn a_run_whose_loop_fails_after_its_start_ends_with_the_error_and_the_session_serves_again() {
    let executor = Arc::new(FailingExecutor {
        script: Arc::new(StubProvider::new(vec![
            text_step("a1", "queued answer"),
            text_step("a2", "next answer"),
        ])),
        fails_next: AtomicBool::new(true),
        fail: Notify::new(),
        temporarily_refuse_resume: AtomicBool::new(false),
        routing_unreachable_next: AtomicBool::new(false),
        close_gate: None,
    });
    let side = Side::new(Arc::clone(&executor)).await;
    let sent = side.send("r1", "first").await;
    assert!(matches!(sent, SendOutcome::Active { .. }), "{sent:?}");
    let queued = side.send("r2", "queued").await;
    assert!(matches!(queued, SendOutcome::Pending { .. }), "{queued:?}");
    executor.fail.notify_one();

    let failed = side.until_state("r1", "error").await;
    assert_eq!(
        failed["error"],
        json!({
            "class": "permanent",
            "message": format!("{:?}", LoopError::Parts(LOOP_FAILED.into())),
            "provider_code": "runner_error",
        }),
        "the run's end carries the loop's error: {failed}"
    );
    side.until_state("r2", "completed").await;

    let next = side.send("r3", "next").await;
    assert!(
        matches!(
            next,
            SendOutcome::Active { .. } | SendOutcome::Finished { .. }
        ),
        "a new send starts a run: {next:?}"
    );
    side.until_state("r3", "completed").await;
}

/// A send that creates its session and is refused before its run starts (here routing can't
/// be reached for its account) leaves nothing behind: the actor closes at once rather than at
/// its idle timeout, which deletes the session it created, so the address has no session again.
#[tokio::test]
async fn a_refused_creating_send_leaves_no_session() {
    let executor = Arc::new(FailingExecutor {
        script: Arc::new(StubProvider::new(vec![text_step("a1", "never asked")])),
        fails_next: AtomicBool::new(false),
        fail: Notify::new(),
        temporarily_refuse_resume: AtomicBool::new(false),
        routing_unreachable_next: AtomicBool::new(true),
        close_gate: None,
    });
    let side = Side::new(Arc::clone(&executor)).await;
    let sent = side.send("r1", "first").await;
    assert!(
        !matches!(
            sent,
            SendOutcome::Active { .. } | SendOutcome::Pending { .. }
        ),
        "{sent:?}"
    );
    let runtime = side.registry.store_runtime().unwrap();
    broca_test_support::wait_until("the refused send's session is deleted", || async {
        match (
            side.registry.slot_state(&side.key),
            runtime.current_view(&side.key).await,
        ) {
            (None, Ok(None)) => Ok(()),
            (slot, view) => Err(format!(
                "slot {slot:?}, session present: {:?}",
                view.map(|view| view.is_some())
            )),
        }
    })
    .await;
    assert!(
        executor.script.calls().is_empty(),
        "no model request was sent"
    );
}

#[cfg(feature = "test-clock")]
#[tokio::test]
async fn send_waits_for_a_refused_creating_send_to_discard_its_session() {
    use broca_records::session_storage::{session_storage_head, StorageClass};
    use std::task::Poll;

    let executor = Arc::new(FailingExecutor {
        script: Arc::new(StubProvider::new(vec![text_step("a1", "fresh answer")])),
        fails_next: AtomicBool::new(false),
        fail: Notify::new(),
        temporarily_refuse_resume: AtomicBool::new(false),
        routing_unreachable_next: AtomicBool::new(true),
        close_gate: Some(Notify::new()),
    });
    let side = Side::new(Arc::clone(&executor)).await;
    let refused = side.send("r1", "refuse before writing a run").await;
    assert!(
        matches!(refused, SendOutcome::RoutingUnavailable(_)),
        "{refused:?}"
    );
    broca_test_support::wait_until("the refused send's actor is closing", || async {
        let slot = side.registry.slot_state(&side.key);
        (slot == Some("closing"))
            .then_some(())
            .ok_or_else(|| format!("slot: {slot:?}"))
    })
    .await;

    let head = session_storage_head(
        &side.dir,
        StorageClass::Ordinary,
        &broca_core::session_addr(&side.key),
    );
    let registry = side.registry.clone();
    let key = side.key.clone();
    // Windows can deny a metadata lookup while the old actor removes the address directory.
    crate::store_open::next_head_probe_for_test(head.clone(), move || {
        if registry.slot_state(&key) == Some("closing") {
            Err(std::io::Error::from_raw_os_error(5))
        } else {
            head.try_exists()
        }
    });
    let mut second = Box::pin(side.try_send_keyed("r2", "start fresh", SendKey::Minted));
    let first_poll = futures::poll!(&mut second);
    let waited = first_poll.is_pending();
    executor.close_gate.as_ref().unwrap().notify_one();
    let sent = match first_poll {
        Poll::Ready(reply) => reply,
        Poll::Pending => second.await,
    };
    assert!(matches!(sent, Ok(SendOutcome::Active { .. })), "{sent:?}");
    assert!(waited, "the send did not wait for cleanup");
    side.until_state("r2", "completed").await;
}

/// A send ordered to start a run when the session is idle (`idle_start`) is answered `pending`,
/// and its run starts in the background. When routing can't be reached for that run's account,
/// the send stays queued: `run.status` and `session.send_status` go on reading `pending`. Its run
/// is asked for again without any later send waking the session, and both then read its end.
#[tokio::test]
async fn an_idle_start_send_routing_cant_admit_yet_is_pending_on_both_surfaces_and_then_runs() {
    let executor = Arc::new(FailingExecutor {
        script: Arc::new(StubProvider::new(vec![text_step("a1", "answered later")])),
        fails_next: AtomicBool::new(false),
        fail: Notify::new(),
        temporarily_refuse_resume: AtomicBool::new(false),
        routing_unreachable_next: AtomicBool::new(true),
        close_gate: None,
    });
    let side = Side::new(Arc::clone(&executor)).await;
    let key = SendKey::SendId("refused".into());
    let request = side.caller.shape("r1", &key, request("first"));
    let sent = side
        .registry
        .route_submission(
            &side.key,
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
                key,
                skip_materialization: false,
                delivery: broca_protocol::Delivery::Queue,
                plan: None,
                order: Some(Box::new(broca_protocol::DeliveryOrder {
                    modes: vec![broca_protocol::DeliveryMode::IdleStart],
                    dedupe_key: None,
                    expires_at_ms: None,
                    template: None,
                })),
            },
        )
        .await
        .expect("the session opens");
    assert!(matches!(sent, SendOutcome::Pending { .. }), "{sent:?}");

    broca_test_support::wait_until("the run is refused once", || async {
        if executor.routing_unreachable_next.load(Ordering::SeqCst) {
            Err("not asked for yet".into())
        } else {
            Ok(())
        }
    })
    .await;
    let send_status = || async {
        let status = side.registry.send_status(&side.key, "refused", None).await;
        serde_json::to_value(status.expect("the send's fate reads")).unwrap()
    };
    // The next try is two seconds away.
    assert_eq!(side.run_status("r1").await["state"], "pending");
    assert_eq!(send_status().await["state"], "pending");
    assert!(
        executor.script.calls().is_empty(),
        "no model request is sent for a run routing can't admit"
    );

    let status = side.until_state("r1", "completed").await;
    assert!(status.get("error").is_none(), "{status}");
    let ended = send_status().await;
    assert_eq!(ended["state"], "finished", "{ended}");
    assert_eq!(ended["reason"], "completed", "{ended}");
    assert_eq!(executor.script.calls().len(), 1);
}

#[tokio::test]
async fn a_failed_admission_of_an_existing_auth_pause_records_an_error() {
    let executor = Arc::new(FailingExecutor {
        script: Arc::new(StubProvider::new(vec![
            super::tests::auth_failure(),
            text_step("a2", "next answer"),
        ])),
        fails_next: AtomicBool::new(false),
        fail: Notify::new(),
        temporarily_refuse_resume: AtomicBool::new(false),
        routing_unreachable_next: AtomicBool::new(false),
        close_gate: None,
    });
    let side = Side::new(executor.clone()).await;
    let key = || SendKey::SendId("synthetic-send".into());
    assert!(matches!(
        side.send_keyed("r1", "first", key()).await,
        SendOutcome::Active { .. }
    ));
    side.until_state("r1", "paused").await;
    executor.fails_next.store(true, Ordering::SeqCst);
    side.send_keyed("r1", "first", key()).await;
    let failed = side.until_state("r1", "error").await;
    assert_eq!(failed["error"]["provider_code"], "runner_error");
    assert!(failed["error"]["message"]
        .as_str()
        .unwrap()
        .contains("resume admission failed"));
    side.send("r2", "next").await;
    side.until_state("r2", "completed").await;
}

/// A dependency that is not ready says nothing permanent about the paused run. Keep the
/// pause and its start intact, then continue the same run when the caller retries later.
#[tokio::test]
async fn a_temporary_admission_failure_keeps_the_pause_for_a_later_resume() {
    use broca_session_store::record::Record;
    let executor = Arc::new(FailingExecutor {
        script: Arc::new(StubProvider::new(vec![
            super::tests::auth_failure(),
            text_step("a2", "recovered answer"),
        ])),
        fails_next: AtomicBool::new(false),
        temporarily_refuse_resume: AtomicBool::new(false),
        fail: Notify::new(),
        routing_unreachable_next: AtomicBool::new(false),
        close_gate: None,
    });
    let side = Side::new(executor.clone()).await;
    let key = || SendKey::SendId("temporary-admission-send".into());
    assert!(matches!(
        side.send_keyed("r1", "first", key()).await,
        SendOutcome::Active { .. }
    ));
    let paused = side.until_state("r1", "paused").await;
    let runtime = side.registry.store_runtime().unwrap();
    let before = runtime
        .current_view(&side.key)
        .await
        .unwrap()
        .unwrap()
        .records_from(0)
        .await
        .unwrap();
    executor
        .temporarily_refuse_resume
        .store(true, Ordering::SeqCst);
    assert!(matches!(
        side.send_keyed("r1", "first", key()).await,
        SendOutcome::Active { .. }
    ));
    broca_test_support::wait_until("temporary admission task parks", || async {
        match side.registry.route_status(&side.key).await.unwrap() {
            crate::actor::LineageStatus::Idle => Ok(()),
            other => Err(format!("{other:?}")),
        }
    })
    .await;
    assert_eq!(side.run_status("r1").await, paused);
    let after = runtime
        .current_view(&side.key)
        .await
        .unwrap()
        .unwrap()
        .records_from(0)
        .await
        .unwrap();
    assert_eq!(
        after.len(),
        before.len(),
        "temporary admission writes no end or other record"
    );
    assert!(!after
        .iter()
        .any(|(_, record)| matches!(record, Record::RunEnd(_))));
    assert!(matches!(
        side.send_keyed("r1", "first", key()).await,
        SendOutcome::Active { .. }
    ));
    side.until_state("r1", "completed").await;
    let records = runtime
        .current_view(&side.key)
        .await
        .unwrap()
        .unwrap()
        .records_from(0)
        .await
        .unwrap();
    assert_eq!(
        records
            .iter()
            .filter(|(_, record)| matches!(record, Record::RunStart(_)))
            .count(),
        1
    );
    assert_eq!(
        records
            .iter()
            .filter(|(_, record)| matches!(record, Record::RunEnd(_)))
            .count(),
        1
    );
    assert!(side.registry.stop_and_seal().await);
}

/// A run already started, with its caller's cancel recorded for its next boundary and no end:
/// its process stopped while the run's model call ran. The session's next open resumes the run,
/// and here the executor refuses that resume at admission, `temporary`ly or not. The run isn't
/// paused, so either way it ends with the refusal, and only then does the send waiting behind it
/// start its run: a session never starts a run over one that hasn't ended.
async fn a_refused_resume_of_a_started_run_ends_it_before_the_next_run(temporary: bool) {
    use broca_session_store::record::Record;
    let original = Arc::new(FailingExecutor {
        script: Arc::new(StubProvider::new(Vec::new())),
        fails_next: AtomicBool::new(true),
        temporarily_refuse_resume: AtomicBool::new(false),
        fail: Notify::new(),
        routing_unreachable_next: AtomicBool::new(false),
        close_gate: None,
    });
    let mut side = Side::new(Arc::clone(&original)).await;
    let sent = side.send("r1", "first").await;
    assert!(matches!(sent, SendOutcome::Active { .. }), "{sent:?}");
    side.registry
        .route_cancel_at(
            &side.key,
            RunId("r1".into()),
            broca_records::record::RunCancelAt::StepBoundary,
        )
        .await
        .expect("the cancel is routed");
    let runtime = side.registry.store_runtime().unwrap();
    broca_test_support::wait_until("the cancel is recorded", || async {
        let records = runtime
            .current_view(&side.key)
            .await
            .unwrap()
            .unwrap()
            .records_from(0)
            .await
            .unwrap();
        if records
            .iter()
            .any(|(_, record)| matches!(record, Record::CancelRequest(_)))
        {
            Ok(())
        } else {
            Err("no cancel yet".to_owned())
        }
    })
    .await;
    // The process stops here, with r1's model call still running: its state root as it lies.
    let stopped = scratch_dir();
    copy_state_without_leases(&side.dir, &stopped);
    original.fail.notify_one();
    side.until_state("r1", "error").await;
    assert!(side.registry.stop_and_seal().await);

    let resumed = Arc::new(FailingExecutor {
        script: Arc::new(StubProvider::new(vec![text_step("a2", "next answer")])),
        fails_next: AtomicBool::new(!temporary),
        temporarily_refuse_resume: AtomicBool::new(temporary),
        fail: Notify::new(),
        routing_unreachable_next: AtomicBool::new(false),
        close_gate: None,
    });
    let mut restarted = Side::at(stopped, side.key.clone(), Arc::clone(&resumed)).await;
    // The same caller sends on: its later sends leave out the tools its first send froze into
    // the session, which a send from a new caller would declare again and be refused for.
    restarted.caller = std::mem::take(&mut side.caller);
    let next = restarted.send("r2", "next").await;
    assert!(
        matches!(
            next,
            SendOutcome::Active { .. } | SendOutcome::Pending { .. }
        ),
        "{next:?}"
    );
    let failed = restarted.until_state("r1", "error").await;
    assert_eq!(failed["error"]["provider_code"], "runner_error", "{failed}");
    if !temporary {
        assert!(
            failed["error"]["message"]
                .as_str()
                .unwrap()
                .contains("resume admission failed"),
            "{failed}"
        );
    }
    restarted.until_state("r2", "completed").await;
    let runtime = restarted.registry.store_runtime().unwrap();
    let records = runtime
        .current_view(&restarted.key)
        .await
        .unwrap()
        .unwrap()
        .records_from(0)
        .await
        .unwrap();
    let mut open: Option<String> = None;
    let mut starts = 0;
    for (seq, record) in &records {
        match record {
            Record::RunStart(start) => {
                assert!(
                    open.is_none(),
                    "run {} starts at seq {seq} while run {open:?} hasn't ended",
                    start.run_id
                );
                open = Some(start.run_id.clone());
                starts += 1;
            }
            Record::RunEnd(end) => {
                assert_eq!(open.as_deref(), Some(end.run_id.as_str()), "seq {seq}");
                open = None;
            }
            _ => {}
        }
    }
    assert_eq!((starts, open), (2, None), "r1 ended, then r2 ran and ended");
    assert!(restarted.registry.stop_and_seal().await);
}

#[tokio::test]
async fn a_permanently_refused_resume_of_a_started_run_ends_it_before_the_next_run() {
    a_refused_resume_of_a_started_run_ends_it_before_the_next_run(false).await;
}

#[tokio::test]
async fn a_temporarily_refused_resume_of_a_started_run_ends_it_before_the_next_run() {
    a_refused_resume_of_a_started_run_ends_it_before_the_next_run(true).await;
}

/// The sender hears that the disk is full, and may send the same message again.
#[cfg(feature = "test-clock")]
#[track_caller]
fn assert_no_room(refused: &SendOutcome) {
    assert!(
        matches!(refused, SendOutcome::Transient(text) if text.starts_with("disk_full: ")),
        "{refused:?}"
    );
}

/// One write to a chat fails because the disk is full. The send it belonged to is refused, and
/// once the disk has room again the next send runs, in the same process and with the chat still
/// open.
#[cfg(feature = "test-clock")]
#[tokio::test]
async fn a_session_whose_write_failed_serves_the_next_send() {
    let executor = Arc::new(FailingExecutor {
        script: Arc::new(StubProvider::new(vec![
            text_step("a1", "first answer"),
            text_step("a3", "third answer"),
        ])),
        fails_next: AtomicBool::new(false),
        fail: Notify::new(),
        temporarily_refuse_resume: AtomicBool::new(false),
        routing_unreachable_next: AtomicBool::new(false),
        close_gate: None,
    });
    let side = Side::new(executor).await;
    let sent = side.send("r1", "first").await;
    assert!(matches!(sent, SendOutcome::Active { .. }), "{sent:?}");
    side.until_state("r1", "completed").await;

    broca_session_store::backend::fill_disk_for_next_append_for_test();
    let refused = side.send("r2", "written to a full disk").await;
    assert_no_room(&refused);

    let sent = side.send("r3", "third").await;
    assert!(
        matches!(sent, SendOutcome::Active { .. }),
        "the disk has room again, but the send was refused: {sent:?}"
    );
    side.until_state("r3", "completed").await;
}

/// The disk fills up while a run is going and another send is already queued. The queued send was
/// acknowledged, so it still runs once the disk has room, after the run the failed write cut.
/// A subscriber that was up to date sees all of it on the stream it had.
#[cfg(feature = "test-clock")]
#[tokio::test]
async fn a_failed_write_during_a_run_loses_no_acknowledged_send() {
    let executor = Arc::new(FailingExecutor {
        script: Arc::new(StubProvider::new(vec![
            text_step("a1", "first answer"),
            text_step("a2", "queued answer"),
            text_step("a4", "last answer"),
        ])),
        fails_next: AtomicBool::new(true),
        fail: Notify::new(),
        temporarily_refuse_resume: AtomicBool::new(false),
        routing_unreachable_next: AtomicBool::new(false),
        close_gate: None,
    });
    let side = Side::new(Arc::clone(&executor)).await;
    side.registry.enable_restart_resumes();
    let sent = side.send("r1", "first").await;
    assert!(matches!(sent, SendOutcome::Active { .. }), "{sent:?}");
    let (sink, mut deliveries) = mpsc::channel(256);
    side.registry
        .route_subscribe(&side.key, crate::fanout::FromCursor::Start, sink)
        .await
        .unwrap();
    let queued = side.send("r2", "queued").await;
    assert!(matches!(queued, SendOutcome::Pending { .. }), "{queued:?}");

    broca_session_store::backend::fill_disk_for_next_append_for_test();
    let refused = side.send("r3", "written to a full disk").await;
    assert_no_room(&refused);
    executor.fail.notify_one();

    broca_test_support::wait_until("the actor closes", || async {
        match side.registry.slot_state(&side.key) {
            None => Ok(()),
            state => Err(format!("{state:?}")),
        }
    })
    .await;
    let sent = side.send("r4", "last").await;
    assert!(
        matches!(
            sent,
            SendOutcome::Active { .. } | SendOutcome::Pending { .. }
        ),
        "{sent:?}"
    );
    for run in ["r1", "r2", "r4"] {
        side.until_state(run, "completed").await;
    }
    let mut finished = Vec::new();
    while finished.len() < 3 {
        let delivery = broca_test_support::wait_for(
            "every run's end on the subscription",
            deliveries.recv(),
            || format!("{finished:?}"),
        )
        .await
        .expect("the stream outlives the actor that failed");
        if let crate::fanout::Delivery::Control(event) = delivery {
            if let Some(broca_protocol::caller::ControlUnit::RunFinished {
                run_id: Some(id), ..
            }) = &event.1
            {
                finished.push(id.0.clone());
            }
        }
    }
    assert_eq!(finished, ["r1", "r2", "r4"]);
}

/// The disk fills up while a run is going and another send is already queued, and nobody asks the
/// chat for anything afterwards. Once the disk has room it goes on by itself: the cut run ends,
/// then the queued send runs, and a subscriber sees both on the stream it had.
#[cfg(feature = "test-clock")]
#[tokio::test]
async fn a_chat_goes_on_by_itself_after_a_failed_write() {
    let executor = Arc::new(FailingExecutor {
        script: Arc::new(StubProvider::new(vec![
            text_step("a1", "first answer"),
            text_step("a2", "queued answer"),
        ])),
        fails_next: AtomicBool::new(true),
        fail: Notify::new(),
        temporarily_refuse_resume: AtomicBool::new(false),
        routing_unreachable_next: AtomicBool::new(false),
        close_gate: None,
    });
    let side = Side::new(Arc::clone(&executor)).await;
    side.registry.enable_restart_resumes();
    side.registry.reopen_soon_for_test();
    let sent = side.send("r1", "first").await;
    assert!(matches!(sent, SendOutcome::Active { .. }), "{sent:?}");
    let (sink, mut deliveries) = mpsc::channel(256);
    side.registry
        .route_subscribe(&side.key, crate::fanout::FromCursor::Start, sink)
        .await
        .unwrap();
    let queued = side.send("r2", "queued").await;
    assert!(matches!(queued, SendOutcome::Pending { .. }), "{queued:?}");
    broca_session_store::backend::fill_disk_for_next_append_for_test();
    executor.fail.notify_one();

    // Only the stream is watched: a status read would open the session.
    let mut finished = Vec::new();
    while finished.len() < 2 {
        let delivery = broca_test_support::wait_for(
            "both runs' ends on the subscription",
            deliveries.recv(),
            || format!("{finished:?}"),
        )
        .await
        .expect("the stream outlives the actor that failed");
        if let crate::fanout::Delivery::Control(event) = delivery {
            if let Some(broca_protocol::caller::ControlUnit::RunFinished {
                run_id: Some(id),
                reason,
                ..
            }) = &event.1
            {
                assert_eq!(*reason, broca_protocol::RunFinishReason::Completed);
                finished.push(id.0.clone());
            }
        }
    }
    assert_eq!(finished, ["r1", "r2"]);
    assert_eq!(side.registry.reopens_for_test(), 1);
}

/// A chat nobody uses closes to give its memory back, and stays closed.
#[tokio::test]
async fn a_chat_that_closed_because_it_was_idle_stays_closed() {
    let executor = Arc::new(FailingExecutor {
        script: Arc::new(StubProvider::new(vec![text_step("a1", "answer")])),
        fails_next: AtomicBool::new(false),
        fail: Notify::new(),
        temporarily_refuse_resume: AtomicBool::new(false),
        routing_unreachable_next: AtomicBool::new(false),
        close_gate: None,
    });
    let dir = scratch_dir();
    let key = BindIdentity::new(dir.join("project"), "store-actor", "s1");
    let idle = std::time::Duration::from_millis(50);
    let side = Side::closing_after(dir, key, executor, idle).await;
    let sent = side.send("r1", "first").await;
    assert!(matches!(sent, SendOutcome::Active { .. }), "{sent:?}");
    side.until_state("r1", "completed").await;
    side.until_closed().await;
    assert_eq!(side.registry.reopens_for_test(), 0);
}

/// The first write of a new chat meets a full disk: its send is refused, the chat holds nothing to
/// go on with and is deleted instead of opened again by itself, and the next send starts it. An app that already
/// watches the chat holds it open, so it then closes for the failed write and not as idle.
#[cfg(feature = "test-clock")]
#[tokio::test]
async fn a_new_session_whose_first_write_failed_serves_the_next_send() {
    for watched in [false, true] {
        let executor = Arc::new(FailingExecutor {
            script: Arc::new(StubProvider::new(vec![text_step("a2", "answer")])),
            fails_next: AtomicBool::new(false),
            fail: Notify::new(),
            temporarily_refuse_resume: AtomicBool::new(false),
            routing_unreachable_next: AtomicBool::new(false),
            close_gate: None,
        });
        let side = Side::new(executor).await;
        // Created here, so that the write that fails is the send's and not the creation's.
        let handle = side
            .registry
            .actor_for_mode(
                &side.key,
                None,
                None,
                false,
                Some(crate::registry::StoreCreation::Send),
            )
            .await
            .unwrap();
        let (sink, _deliveries) = mpsc::channel(256);
        if watched {
            side.registry
                .route_subscribe(&side.key, crate::fanout::FromCursor::Start, sink)
                .await
                .unwrap();
        }
        broca_session_store::backend::fill_disk_for_next_append_for_test();
        let refused = side.send("r1", "written to a full disk").await;
        assert_no_room(&refused);
        drop(handle);
        side.until_closed().await;
        assert_eq!(side.registry.reopens_for_test(), 0, "watched={watched}");
        // Nobody may ever write to it again, so an empty chat would stay for good.
        let addr = broca_core::session_addr(&side.key);
        let kept = broca_records::session_storage::session_storage_class(&side.dir, &addr);
        assert!(
            kept.unwrap().is_none(),
            "watched={watched}: an empty chat is left"
        );

        let sent = side.send("r2", "again").await;
        assert!(matches!(sent, SendOutcome::Active { .. }), "{sent:?}");
        side.until_state("r2", "completed").await;
    }
}

/// A run ends, but the disk is full and its end isn't written, and then the process is
/// replaced. The log still shows the run unfinished, so the next process must find the session
/// by itself and carry the run on, though the actor that closed held the run as ended in memory.
/// Only a registered session is found: a boot reads no other session of this storage class.
#[cfg(feature = "test-clock")]
#[tokio::test]
async fn a_run_whose_end_was_not_written_is_recovered_at_the_next_start() {
    use broca_records::session_storage::StorageClass;
    use broca_session_store::record::Record;
    let executor = |script, fails| {
        Arc::new(FailingExecutor {
            script: Arc::new(StubProvider::new(script)),
            fails_next: AtomicBool::new(fails),
            fail: Notify::new(),
            temporarily_refuse_resume: AtomicBool::new(false),
            routing_unreachable_next: AtomicBool::new(false),
            close_gate: None,
        })
    };
    let failing = executor(Vec::new(), true);
    let side = Side::new(Arc::clone(&failing)).await;
    // As an earlier boot leaves it: without the mark that the registrations are complete, a boot
    // looks at every session.
    let root = StorageClass::Ordinary.store_root(&side.dir);
    crate::store_open::recovery_index::prepare_complete_for_test(&root).unwrap();

    let sent = side.send("r1", "first").await;
    assert!(matches!(sent, SendOutcome::Active { .. }), "{sent:?}");
    let runtime = side.registry.store_runtime().unwrap();
    broca_test_support::wait_until("the run waits for its model", || async {
        let view = runtime.current_view(&side.key).await.unwrap().unwrap();
        let records = view.open_log_records().await.unwrap();
        match records.last() {
            Some((_, Record::StepStart(_))) => Ok(()),
            other => Err(format!("{other:?}")),
        }
    })
    .await;
    // The step's start is written without waiting for the disk, and a session with such records
    // stays registered whatever failed. A message queued and withdrawn forces everything so far
    // to disk, so that only the failed write is left to keep the registration.
    let SendOutcome::Pending { submission_id, .. } = side.send("r2", "second").await else {
        panic!("a send behind a running run queues")
    };
    let withdrawn = side.registry.route_retract(&side.key, submission_id).await;
    assert_eq!(withdrawn.unwrap(), crate::actor::RetractOutcome::Retracted);
    // The run's end is the next record its actor writes.
    broca_session_store::backend::fill_disk_for_next_append_for_test();
    failing.fail.notify_one();
    broca_test_support::wait_until("the actor closes", || async {
        match side.registry.slot_state(&side.key) {
            None => Ok(()),
            state => Err(format!("{state:?}")),
        }
    })
    .await;

    let next = executor(vec![text_step("a1", "answer")], false);
    let restarted = Side::at(side.dir.clone(), side.key.clone(), Arc::clone(&next)).await;
    restarted.registry.enable_restart_resumes();
    let sweep = restarted
        .registry
        .recover_store_crash_orphans()
        .await
        .unwrap();
    assert_eq!(sweep.recovered, 1, "{sweep:?}");
    broca_test_support::wait_until("the run asks its model again", || async {
        match next.script.calls().len() {
            1 => Ok(()),
            calls => Err(format!("{calls} calls")),
        }
    })
    .await;
    restarted.until_state("r1", "completed").await;
}

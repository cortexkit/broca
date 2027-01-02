use super::tests::{
    auth_failure, bind, deployment, executor, idle, request, send_with, text_step, triple,
    Commands, ADDR,
};
use super::*;
use crate::session_cmd::SendKey;
use broca_core::OutputEvent;
use broca_records::session_storage::StorageClass;
use broca_session_loop::parts::{MemoryParts, SharedParts};
use broca_session_store::backend::{MemoryBackend, SessionAddr};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

struct CountAdmissions {
    inner: tests::LoopExecutor,
    /// While set, a paused run's sign-in can't be read.
    unreadable: AtomicBool,
    calls: AtomicUsize,
    /// Whether a fresh run's account is one routing chose, the kind a sign-in pause can ask
    /// routing to move off.
    routed: bool,
}

#[async_trait::async_trait]
impl RunExecutor for CountAdmissions {
    async fn execute_on_store(
        &self,
        mut job: StoreRunJob,
        out: mpsc::Sender<OutputEvent>,
    ) -> StoreRunEnd {
        self.calls.fetch_add(1, Ordering::SeqCst);
        if job.mode != StoreRunMode::Fresh && self.unreadable.load(Ordering::SeqCst) {
            return StoreRunEnd {
                parts: job.parts,
                result: Err(StoreRunError::Admission(
                    broca_core::RunError::CredentialsUnavailable,
                )),
            };
        }
        if job.mode == StoreRunMode::Fresh && self.routed {
            job.control.auth_selection = Some(serde_json::from_value(serde_json::json!({
                "credential_id":"credential-a","account_ref":"account-a","auth_method":"oauth",
                "account_decision":{"path":"routed","admission_id":"r1","decision_id":"decision-a","conversation_key":"conversation"}
            })).unwrap());
        }
        self.inner.execute_on_store(job, out).await
    }
}

pub(super) struct ProbeFixture {
    pub(super) actor: StoreActor<&'static MemoryBackend>,
    runner: Arc<CountAdmissions>,
    pub(super) registry: crate::registry::LineageRegistry,
    backend: &'static MemoryBackend,
}

async fn paused_probe(label: &str) -> ProbeFixture {
    paused_on(label, true, 0).await
}

/// A registry for an actor that a test serves itself. It opens no session.
pub(super) fn registry_over(
    label: &str,
    executor: Arc<dyn RunExecutor>,
) -> crate::registry::LineageRegistry {
    let root =
        broca_test_support::scratch_root().join(format!("sign-in-{label}-{}", std::process::id()));
    let leases = Arc::new(broca_core::FileLeaseStore::new(root.join("leases")));
    let opener = crate::opener::DefaultOpener::new(
        leases,
        executor,
        std::sync::Arc::new(crate::store_open::StoreSlot::awaiting_key(
            std::path::Path::new("/nonexistent-broca-test-store"),
            1,
        )),
    );
    crate::registry::LineageRegistry::new(Arc::new(opener))
}

/// A session whose first run paused for sign-in, its account routed or not, and an actor over it
/// that hasn't opened yet.
/// A session whose run paused for sign-in, on an account routing chose when `routed`, and
/// started `started_ms_ago` before the wall clock the recovery sweep reads.
pub(super) async fn paused_on(label: &str, routed: bool, started_ms_ago: u64) -> ProbeFixture {
    paused_on_with_key(label, routed, started_ms_ago, SendKey::Minted).await
}

async fn paused_on_with_key(
    label: &str,
    routed: bool,
    started_ms_ago: u64,
    key: SendKey,
) -> ProbeFixture {
    let backend: &'static MemoryBackend = Box::leak(Box::default());
    let parts = SharedParts::new(Box::new(MemoryParts::default()));
    let mut inner = executor(vec![auth_failure(), text_step("answer", "done")], None);
    let started = broca_core::clock::epoch_millis().unwrap() - started_ms_ago;
    inner.start_time = Some(Arc::new(std::sync::Mutex::new(Some(started))));
    let runner = Arc::new(CountAdmissions {
        inner,
        unreadable: AtomicBool::new(false),
        calls: AtomicUsize::new(0),
        routed,
    });
    let session = Session::create(
        backend,
        SessionAddr(ADDR.into()),
        triple(),
        &deployment(),
        false,
    )
    .await
    .unwrap();
    let (tx, rx) = mpsc::unbounded_channel();
    let commands = Commands::over(tx, backend);
    let task = tokio::spawn(
        StoreActor::new(bind(), session, runner.clone(), Box::new(parts.clone())).serve(rx),
    );
    send_with(&commands, "r1", request("first"), key).await;
    idle(&commands).await;
    drop(commands);
    drop(task.await.unwrap());
    assert_eq!(runner.calls.load(Ordering::SeqCst), 1);

    let registry = registry_over(label, runner.clone());
    let session = Session::load(backend, SessionAddr(ADDR.into()), &triple(), &deployment())
        .await
        .unwrap();
    let mut actor = StoreActor::new(bind(), session, runner.clone(), Box::new(parts));
    actor.registry = Some(registry.handle());
    ProbeFixture {
        actor,
        runner,
        registry,
        backend,
    }
}

/// A run paused for sign-in on an account routing didn't choose owes a boot nothing: opening
/// leaves the pause as it is, so the actor retires the session's recovery registration and the
/// next boot doesn't open it. The same pause on a routed account stays registered, since opening
/// asks routing to move the run, and so does one on a run started longer ago than a sign-in may
/// be waited for, since opening ends that run if its pause is as old. A kept chat's stays
/// registered too, since opening goes on with it once the sign-in works.
#[tokio::test]
async fn only_a_routed_old_or_kept_sign_in_pause_stays_registered_for_recovery() {
    const DAY_MS: u64 = 24 * 60 * 60 * 1000;
    for (routed, started_ms_ago, class, registered) in [
        (false, 0, StorageClass::Ordinary, false),
        (true, 0, StorageClass::Ordinary, true),
        (false, 13 * DAY_MS, StorageClass::Ephemeral, false),
        (false, 15 * DAY_MS, StorageClass::Ordinary, true),
        (false, 0, StorageClass::Durable, true),
    ] {
        let label = format!("{routed}-{started_ms_ago}-{}", class.name());
        let fixture = paused_on(&format!("registered-{label}"), routed, started_ms_ago).await;
        let index = broca_test_support::scratch_root()
            .join(format!("sign-in-index-{label}-{}", std::process::id()));
        // The actor registers and retires the session under its key's address.
        let addr = SessionAddr(broca_core::session_addr(&bind()));
        crate::store_open::recovery::register_candidate(&index, &addr).unwrap();
        let actor = fixture
            .actor
            .with_class_placement(class, vec!["head".into()])
            .with_recovery_index(index.clone());
        let (tx, rx) = mpsc::unbounded_channel();
        let commands = Commands::over(tx, fixture.backend);
        let task = tokio::spawn(actor.serve(rx));
        idle(&commands).await;
        assert_eq!(
            crate::store_open::recovery_index::registered_for_test(&index, &addr),
            registered,
            "{label}: whether the session is still registered after its open"
        );
        drop(commands);
        drop(task.await.unwrap());
        drop(fixture.registry);
        let _ = std::fs::remove_dir_all(index);
    }
}

/// A turn that has waited for a sign-in longer than 14 days ends when its chat is opened, whoever
/// chose its account: the chat is no longer registered for the next start, and takes messages
/// again. A pause that isn't as old stays.
#[tokio::test]
async fn opening_a_chat_ends_a_sign_in_pause_older_than_fourteen_days() {
    const DAY_MS: u64 = 24 * 60 * 60 * 1000;
    for (routed, days) in [(false, 13), (false, 15), (true, 15)] {
        let label = format!("old-pause-{routed}-{days}");
        let mut fixture = paused_on(&label, routed, 20 * DAY_MS).await;
        let paused_at = broca_core::clock::epoch_millis().unwrap() - days * DAY_MS;
        let pause = Record::Pause(broca_session_store::record::Pause {
            run_id: "r1".into(),
            reason: broca_protocol::PauseReason::AuthRequired,
            ts_ms: Some(paused_at),
            error: Some(
                serde_json::json!({"class": "auth", "message": "Sign in again", "provider_code": "needs_reauth"})
                    .into(),
            ),
            account_limit: None,
            spend_limit: None,
            unsettled: None,
            routing_admission: None,
        });
        fixture.actor.append_own(pause).await.unwrap();
        let index = broca_test_support::scratch_root()
            .join(format!("sign-in-index-{label}-{}", std::process::id()));
        let addr = SessionAddr(broca_core::session_addr(&bind()));
        crate::store_open::recovery::register_candidate(&index, &addr).unwrap();
        let actor = fixture.actor.with_recovery_index(index.clone());
        let (tx, rx) = mpsc::unbounded_channel();
        let commands = Commands::over(tx, fixture.backend);
        let task = tokio::spawn(actor.serve(rx));
        idle(&commands).await;
        let ends = days > 14;
        assert_eq!(
            crate::store_open::recovery_index::registered_for_test(&index, &addr),
            !ends,
            "{label}"
        );
        let answer = send_with(&commands, "r2", request("second"), SendKey::Minted).await;
        if ends {
            assert!(
                matches!(&answer, SendOutcome::Active { run_id, .. } if run_id.0 == "r2"),
                "{label}: {answer:?}"
            );
            idle(&commands).await;
        } else {
            assert!(
                matches!(&answer, SendOutcome::RunPaused { run_id, .. } if run_id.0 == "r1"),
                "{label}: {answer:?}"
            );
        }
        drop(commands);
        let session = task.await.unwrap();
        let records = session.open_log_records().await.unwrap();
        let end = records.iter().find_map(|(_, record)| match record {
            Record::RunEnd(end) if end.run_id == "r1" => Some(end),
            _ => None,
        });
        assert_eq!(end.is_some(), ends, "{label}");
        if let Some(end) = end {
            assert_eq!(end.reason, broca_protocol::RunFinishReason::Interrupted);
            assert_eq!(
                end.error.as_ref().unwrap().parse()["message"],
                "this run waited 15 days for a sign-in, longer than the 14-day limit, and was ended"
            );
        }
        assert_eq!(
            fixture.runner.calls.load(Ordering::SeqCst),
            if ends { 2 } else { 1 },
            "{label}: the old turn is ended without running it"
        );
        drop(fixture.registry);
        let _ = std::fs::remove_dir_all(index);
    }
}

/// A recovery register whose folder is gone, so that registering a chat fails until
/// `register_candidate` makes it again.
fn missing_register(label: &str) -> std::path::PathBuf {
    let index = broca_test_support::scratch_root()
        .join(format!("no-recovery-index-{label}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&index);
    index
}

/// How `r1` ended.
async fn end_of_r1(
    session: &Session<&'static MemoryBackend>,
) -> Option<broca_protocol::RunFinishReason> {
    let records = session.open_log_records().await.unwrap();
    records.iter().find_map(|(_, record)| match record {
        Record::RunEnd(end) if end.run_id == "r1" => Some(end.reason),
        _ => None,
    })
}

/// A person stops a paused turn while the register of chats to recover can't be written. The turn
/// ends all the same, and the chat takes messages again once the register can be written.
#[tokio::test]
async fn a_paused_turn_is_stopped_without_the_recovery_register() {
    let fixture = paused_on("stop-unregistered", false, 0).await;
    let index = missing_register("stop");
    let addr = SessionAddr(broca_core::session_addr(&bind()));
    let actor = fixture.actor.with_recovery_index(index.clone());
    let (tx, rx) = mpsc::unbounded_channel();
    let commands = Commands::over(tx, fixture.backend);
    let task = tokio::spawn(actor.serve(rx));
    idle(&commands).await;
    let (reply, stopped) = oneshot::channel();
    commands
        .send(LineageCmd::Cancel {
            run_id: RunId("r1".into()),
            at: broca_records::record::RunCancelAt::Now,
            reply,
        })
        .unwrap();
    assert_eq!(stopped.await.unwrap(), CancelOutcome::Ack);
    idle(&commands).await;

    crate::store_open::recovery::register_candidate(&index, &addr).unwrap();
    let answer = send_with(&commands, "r2", request("second"), SendKey::Minted).await;
    assert!(
        matches!(&answer, SendOutcome::Active { run_id, .. } if run_id.0 == "r2"),
        "{answer:?}"
    );
    idle(&commands).await;
    drop(commands);
    let session = task.await.unwrap();
    assert_eq!(
        end_of_r1(&session).await,
        Some(broca_protocol::RunFinishReason::Cancelled)
    );
    let _ = std::fs::remove_dir_all(index);
}

/// A turn that waits for a restart isn't given up because the register can't be written at the
/// moment it is to go on. It is tried again and goes on.
#[tokio::test(start_paused = true)]
async fn a_turn_goes_on_after_a_restart_once_the_recovery_register_can_be_written() {
    let mut fixture = paused_on("restart-unregistered", false, 0).await;
    let paused = Record::Pause(broca_session_store::record::Pause {
        run_id: "r1".into(),
        reason: broca_protocol::PauseReason::Restart,
        ts_ms: broca_core::clock::epoch_millis(),
        error: None,
        account_limit: None,
        spend_limit: None,
        unsettled: None,
        routing_admission: None,
    });
    fixture.actor.append_own(paused).await.unwrap();
    fixture.registry.enable_restart_resumes();
    let index = missing_register("restart");
    let addr = SessionAddr(broca_core::session_addr(&bind()));
    let actor = fixture.actor.with_recovery_index(index.clone());
    let (tx, rx) = mpsc::unbounded_channel();
    let commands = Commands::over(tx, fixture.backend);
    let task = tokio::spawn(actor.serve(rx));
    idle(&commands).await;
    assert_eq!(fixture.runner.calls.load(Ordering::SeqCst), 1);

    crate::store_open::recovery::register_candidate(&index, &addr).unwrap();
    broca_test_support::wait_until("the turn goes on", || async {
        match fixture.runner.calls.load(Ordering::SeqCst) {
            2 => Ok(()),
            calls => Err(format!("{calls} runs asked for")),
        }
    })
    .await;
    idle(&commands).await;
    drop(commands);
    let session = task.await.unwrap();
    assert_eq!(
        end_of_r1(&session).await,
        Some(broca_protocol::RunFinishReason::Completed)
    );
    let _ = std::fs::remove_dir_all(index);
}

/// A chat that is kept goes on with its paused run by itself: when it opens and the sign-in works
/// again, and when the usable sign-ins change while it is open. A look that fails leaves the pause
/// as it was. The run of any other session waits for its caller to send it again.
#[tokio::test]
async fn a_kept_chats_run_goes_on_once_its_sign_in_works() {
    for (class, routed) in [
        (StorageClass::Durable, false),
        (StorageClass::Durable, true),
        (StorageClass::Ordinary, false),
        (StorageClass::Ephemeral, false),
    ] {
        for works_at_open in [true, false] {
            let label = format!("goes-on-{}-{routed}-{works_at_open}", class.name());
            let ProbeFixture {
                actor,
                runner,
                registry,
                backend,
            } = paused_on(&label, routed, 0).await;
            let actor = actor.with_class_placement(class, vec!["head".into()]);
            let before = actor.session.next_seq();
            runner.unreadable.store(!works_at_open, Ordering::SeqCst);
            registry.enable_restart_resumes();
            let (tx, rx) = mpsc::unbounded_channel();
            let commands = Commands::over(tx, backend);
            let task = tokio::spawn(actor.serve(rx));
            idle(&commands).await;
            let kept = class == StorageClass::Durable;
            assert_eq!(
                runner.calls.load(Ordering::SeqCst),
                1 + usize::from(kept),
                "{label}: looks at the open"
            );
            if !works_at_open {
                runner.unreadable.store(false, Ordering::SeqCst);
                registry.sign_ins_changed().await;
                if kept {
                    broca_test_support::wait_until("the chat looks again", || async {
                        match runner.calls.load(Ordering::SeqCst) {
                            3 => Ok(()),
                            calls => Err(format!("{calls} calls")),
                        }
                    })
                    .await;
                }
                idle(&commands).await;
            }
            drop(commands);
            let session = task.await.unwrap();
            let run = session.operations().run.as_ref().unwrap();
            if kept {
                assert_eq!(
                    run.finished,
                    Some(broca_protocol::RunFinishReason::Completed),
                    "{label}"
                );
            } else {
                assert_eq!(
                    run.paused,
                    Some(broca_protocol::PauseReason::AuthRequired),
                    "{label}"
                );
                assert_eq!(session.next_seq(), before, "{label}: nothing is written");
                assert_eq!(runner.calls.load(Ordering::SeqCst), 1, "{label}");
            }
        }
    }
}

/// A look that fails writes nothing and ends nothing, however often the sign-ins change.
#[tokio::test]
async fn a_look_that_fails_leaves_a_kept_chats_run_paused() {
    let ProbeFixture {
        actor,
        runner,
        registry,
        backend,
    } = paused_on("still-lost", false, 0).await;
    let actor = actor.with_class_placement(StorageClass::Durable, vec!["head".into()]);
    let before = actor.session.next_seq();
    runner.unreadable.store(true, Ordering::SeqCst);
    registry.enable_restart_resumes();
    let (tx, rx) = mpsc::unbounded_channel();
    let commands = Commands::over(tx, backend);
    let task = tokio::spawn(actor.serve(rx));
    idle(&commands).await;
    for looks in 2..4 {
        registry.sign_ins_changed().await;
        broca_test_support::wait_until("the chat looks again", || async {
            match runner.calls.load(Ordering::SeqCst) {
                calls if calls == looks + 1 => Ok(()),
                calls => Err(format!("{calls} calls")),
            }
        })
        .await;
        idle(&commands).await;
    }
    drop(commands);
    let session = task.await.unwrap();
    let run = session.operations().run.as_ref().unwrap();
    assert_eq!(run.paused, Some(broca_protocol::PauseReason::AuthRequired));
    assert_eq!(run.finished, None);
    assert_eq!(session.next_seq(), before);
}

/// How long the probe tests' actors wait idle before their idle deadline.
const IDLE_TTL: std::time::Duration = std::time::Duration::from_secs(30);

#[tokio::test]
async fn a_sign_in_retry_during_accepting_drain_keeps_its_turn_receipt() {
    use cortexkit_role_llm_runner::send::{delivered_as, Delivered};

    let send_key = || SendKey::SendId("first-send".into());
    let ProbeFixture {
        actor,
        runner,
        registry,
        backend,
    } = paused_on_with_key("retry-during-drain", false, 0, send_key()).await;
    let before = actor.session.open_log_records().await.unwrap();
    let (tx, rx) = mpsc::unbounded_channel();
    let commands = Commands::over(tx, backend);
    let task = tokio::spawn(actor.serve(rx));
    idle(&commands).await;
    registry.begin_accepting_drain(u64::MAX);

    assert_eq!(
        send_with(&commands, "r1", request("first"), send_key()).await,
        SendOutcome::Paused {
            run_id: RunId("r1".into()),
            reason: broca_protocol::PauseReason::AuthRequired,
            delivered: Some(Delivered::new(delivered_as::TURN).with_ref("r1")),
        }
    );
    drop(commands);
    let session = task.await.unwrap();
    assert_eq!(runner.calls.load(Ordering::SeqCst), 1, "no resume started");
    assert_eq!(
        serde_json::to_value(session.open_log_records().await.unwrap()).unwrap(),
        serde_json::to_value(before).unwrap(),
        "answering the retry did not change the durable pause"
    );
}

#[tokio::test(start_paused = true)]
async fn actor_open_sign_in_probe_waits_for_dependency_readiness() {
    let ProbeFixture {
        actor,
        runner,
        registry,
        backend,
    } = paused_probe("ready").await;
    let (tx, rx) = mpsc::unbounded_channel();
    let commands = Commands::over(tx, backend);
    let task = tokio::spawn(actor.serve_idle(rx, IDLE_TTL));
    idle(&commands).await;
    assert_eq!(
        runner.calls.load(Ordering::SeqCst),
        1,
        "opening before readiness must not resolve credentials or ask"
    );
    // Two idle deadlines pass, well inside the two minutes an owed probe may hold the actor.
    tokio::time::advance(IDLE_TTL * 2).await;
    let (reply, response) = oneshot::channel();
    commands
        .send(LineageCmd::Status { reply })
        .expect("an idle deadline must not retire an actor with an owed probe");
    assert_eq!(
        response
            .await
            .expect("an idle deadline must preserve the owed probe"),
        crate::session_cmd::LineageStatus::Idle
    );
    assert!(!task.is_finished());
    registry.enable_restart_resumes();
    broca_test_support::wait_until("ready actor starts its owed sign-in probe", || async {
        if runner.calls.load(Ordering::SeqCst) == 2 {
            Ok(())
        } else {
            Err("probe not started".into())
        }
    })
    .await;
    drop(commands);
    drop(task.await.unwrap());
}

#[tokio::test]
async fn stopping_before_sign_in_probe_readiness_keeps_the_pause_without_writes() {
    let ProbeFixture {
        mut actor,
        runner,
        registry: _registry,
        backend,
    } = paused_probe("stop-before-ready").await;
    let before = actor.session.open_log_records().await.unwrap();
    let stop = CancellationToken::new();
    let stopping = stop.clone();
    let (tx, rx) = mpsc::unbounded_channel();
    let commands = Commands::over(tx, backend);
    let task = tokio::spawn(async move {
        let mut receiver = super::Commands::from(rx);
        let exit = actor
            .serve_until_exit(&mut receiver, Some(&stopping), None, None, None)
            .await;
        assert!(matches!(exit, Exit::Stop));
        actor.stop_for_shutdown().await;
        actor.collect_on_exit(&exit).await;
        actor.into_session()
    });
    idle(&commands).await;
    assert_eq!(runner.calls.load(Ordering::SeqCst), 1);
    stop.cancel();
    let session = task.await.unwrap();
    assert_eq!(runner.calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        session.operations().run.as_ref().unwrap().paused,
        Some(broca_protocol::PauseReason::AuthRequired)
    );
    assert_eq!(
        serde_json::to_value(session.open_log_records().await.unwrap()).unwrap(),
        serde_json::to_value(before).unwrap()
    );
}

#[tokio::test(start_paused = true)]
async fn an_open_probe_readiness_hold_expires_two_minutes_after_open() {
    let ProbeFixture {
        actor,
        runner,
        registry: _registry,
        backend,
    } = paused_probe("readiness-deadline").await;
    let before = actor.session.open_log_records().await.unwrap();
    let (tx, rx) = mpsc::unbounded_channel();
    let commands = Commands::over(tx, backend);
    let mut task = tokio::spawn(actor.serve_idle(rx, IDLE_TTL));
    idle(&commands).await;
    tokio::time::advance(std::time::Duration::from_secs(119)).await;
    let (reply, answer) = oneshot::channel();
    commands.send(LineageCmd::Status { reply }).unwrap();
    answer
        .await
        .expect("the hold still applies before two minutes");
    assert_eq!(runner.calls.load(Ordering::SeqCst), 1);
    tokio::time::advance(std::time::Duration::from_secs(2)).await;
    let session = tokio::time::timeout(IDLE_TTL * 2, &mut task)
        .await
        .expect("an expired readiness hold must allow normal idle retirement")
        .unwrap();
    assert_eq!(runner.calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        session.operations().run.as_ref().unwrap().paused,
        Some(broca_protocol::PauseReason::AuthRequired)
    );
    assert_eq!(
        serde_json::to_value(session.open_log_records().await.unwrap()).unwrap(),
        serde_json::to_value(before).unwrap()
    );
}

#[tokio::test(start_paused = true)]
async fn readiness_wakes_an_owed_open_probe_without_a_caller_command() {
    let ProbeFixture {
        actor,
        runner,
        registry,
        backend,
    } = paused_probe("readiness-poll").await;
    let (tx, rx) = mpsc::unbounded_channel();
    let commands = Commands::over(tx, backend);
    let task = tokio::spawn(actor.serve(rx));
    idle(&commands).await;
    registry.enable_restart_resumes();
    tokio::time::timeout(
        std::time::Duration::from_secs(1),
        broca_test_support::wait_until("ready probe wakes promptly", || async {
            if runner.calls.load(Ordering::SeqCst) == 2 {
                Ok(())
            } else {
                Err("probe is asleep".into())
            }
        }),
    )
    .await
    .expect("readiness must be noticed without a command or a long idle deadline");
    idle(&commands).await;
    assert_eq!(runner.calls.load(Ordering::SeqCst), 2);
    drop(commands);
    drop(task.await.unwrap());
}

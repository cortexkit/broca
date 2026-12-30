use super::*;
use tokio_util::sync::CancellationToken;

#[cfg(feature = "test-clock")]
mod classes;

#[derive(Clone, Copy)]
enum BlockAt {
    Admission,
    #[cfg(feature = "test-clock")]
    StoredHead,
}

pub(super) struct ResumeGate {
    key: BindIdentity,
    at: BlockAt,
    reached: CancellationToken,
    release: Notify,
}

impl ResumeGate {
    pub(super) async fn before_run(
        gates: &[Arc<Self>],
        mode: crate::executor::StoreRunMode,
        key: &BindIdentity,
    ) {
        if mode != crate::executor::StoreRunMode::Resume {
            return;
        }
        if let Some(gate) = gates.iter().find(|gate| &gate.key == key) {
            if matches!(gate.at, BlockAt::Admission) {
                // Block before the real loop can clear the durable pause, so the actor's recovery
                // reply must still be outstanding when the other chats resume.
                gate.reached.cancel();
                gate.release.notified().await;
            }
        } else if let [gate] = gates {
            // Even if the other jobs start first, they cannot clear their pauses before the
            // first chat reaches its gate.
            gate.reached.cancelled().await;
        }
    }
}

async fn encrypted_rig(dir: std::path::PathBuf, key: BindIdentity, provider: Cutting) -> Rig {
    Rig::at_with_executor(
        dir,
        key,
        CutExecutor {
            provider,
            live: None,
            base: executor(Vec::new(), None),
        },
        None,
        Cipher::XChaCha20Poly1305,
    )
    .await
}

#[tokio::test]
async fn other_encrypted_chats_resume_while_the_first_recovery_is_blocked() {
    assert_independent_recovery(BlockAt::Admission).await;
}

#[cfg(feature = "test-clock")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn other_encrypted_chats_resume_while_the_first_head_read_is_blocked() {
    assert_independent_recovery(BlockAt::StoredHead).await;
}

#[cfg(feature = "test-clock")]
#[tokio::test]
async fn a_panicking_recovery_candidate_does_not_skip_other_chats() {
    let dir = scratch_dir();
    let mut keys = ["chat-1", "chat-2", "chat-3"]
        .map(|chat| BindIdentity::new(dir.join("project"), "restart-cut", chat));
    keys.sort_by_key(broca_core::session_addr);
    let [first, second, third] = keys;
    let mut original = encrypted_rig(
        dir,
        first.clone(),
        Cutting::new(3, Vec::new(), Vec::new()).on_seal(OnSeal::HandsOver),
    )
    .await;
    for key in [&first, &second, &third] {
        original.key = key.clone();
        original.send_and_hang(request("hello")).await;
    }
    original.stop().await;

    let reboot = encrypted_rig(
        original.snapshot_dir(false),
        first.clone(),
        Cutting::new(0, Vec::new(), [whole_answer(), whole_answer()].concat()),
    )
    .await;
    reboot.registry.enable_restart_resumes();
    let addr = broca_core::session_addr(&first);
    let runtime = reboot.registry.store_runtime().unwrap();
    assert!(runtime
        .recovery_head_read_hook
        .set(Box::new(move |candidate| {
            assert_ne!(candidate.0, addr, "injected candidate panic");
        }))
        .is_ok());

    let sweep = reboot.registry.recover_store_crash_orphans().await;
    let was_later_chat_opened = reboot.registry.slot_state(&third).is_some();
    reboot.stop().await;
    assert!(
        was_later_chat_opened,
        "the last chat was never scheduled: {sweep:?}"
    );
    let sweep = sweep.expect("candidate panic should be reported without failing the sweep");
    assert_eq!(sweep.recovered, 2);
    assert_eq!(sweep.failed.len(), 1);
    assert_eq!(sweep.unfinished.len(), 1);
    let (_, unfinished_addr) = &sweep.unfinished[0];
    assert_eq!(unfinished_addr.0, broca_core::session_addr(&first));
}

#[cfg(feature = "test-clock")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stopping_the_sweep_does_not_wait_for_a_blocked_head_read() {
    use broca_records::session_storage::StorageClass;

    let dir = scratch_dir();
    let key = BindIdentity::new(dir.join("project"), "restart-cut", "blocked-on-stop");
    let rig = encrypted_rig(
        dir,
        key.clone(),
        Cutting::new(1, Vec::new(), Vec::new()).on_seal(OnSeal::HandsOver),
    )
    .await;
    rig.send_and_hang(request("hello")).await;
    rig.stop().await;

    let reboot = encrypted_rig(
        rig.snapshot_dir(false),
        key,
        Cutting::new(0, Vec::new(), whole_answer()),
    )
    .await;
    let reached = CancellationToken::new();
    let release = hold_recovery_head(&reboot, &reboot.key, reached.clone());
    let registry = reboot.registry.clone();
    let sweep = tokio::spawn(async move { registry.recover_store_crash_orphans().await });
    broca_test_support::wait_for("the blocked head read", reached.cancelled(), || {
        "no candidate reached the synchronous read".into()
    })
    .await;
    reboot.registry.begin_stop();
    let sweep = broca_test_support::wait_for("the stopped sweep to return", sweep, || {
        "shutdown is still waiting for the blocked head read".into()
    })
    .await
    .unwrap()
    .unwrap();
    assert_eq!(sweep.recovered, 0);
    assert!(sweep.stopped);
    let root = StorageClass::Ordinary.store_root(&reboot.dir);
    assert!(!root.join("recovery-candidates/complete").exists());
    release.send(()).unwrap();
    reboot.stop().await;
}

#[cfg(feature = "test-clock")]
fn hold_recovery_head(
    rig: &Rig,
    key: &BindIdentity,
    reached: CancellationToken,
) -> std::sync::mpsc::Sender<()> {
    let (release, latch) = std::sync::mpsc::channel();
    let latch = std::sync::Mutex::new(latch);
    let address = broca_core::session_addr(key);
    let runtime = rig.registry.store_runtime().unwrap();
    assert!(runtime
        .recovery_head_read_hook
        .set(Box::new(move |addr| {
            if addr.0 == address {
                reached.cancel();
                // Block the thread reading the stored head. Dropping the sender also lets this
                // read finish if an assertion fails before release.
                let _ = latch.lock().unwrap().recv();
            }
        }))
        .is_ok());
    release
}

/// However many chats go on after a restart, only so many are opened at once. The next one is
/// opened when a turn goes on.
#[tokio::test]
async fn only_so_many_turns_start_at_once_after_a_restart() {
    use crate::store_open::recovery::MAX_OPENS;

    let dir = scratch_dir();
    let chats = MAX_OPENS + 1;
    let keys: Vec<_> = (0..chats)
        .map(|chat| BindIdentity::new(dir.join("project"), "restart-cut", format!("chat-{chat}")))
        .collect();
    let mut original = encrypted_rig(
        dir,
        keys[0].clone(),
        Cutting::new(chats, Vec::new(), Vec::new()).on_seal(OnSeal::HandsOver),
    )
    .await;
    for key in &keys {
        original.key = key.clone();
        original.send_and_hang(request("hello")).await;
    }
    original.stop().await;

    let answers = std::iter::repeat_with(whole_answer).take(chats).flatten();
    let mut provider = Cutting::new(0, Vec::new(), answers.collect());
    let gates: Vec<_> = keys
        .iter()
        .map(|key| {
            Arc::new(ResumeGate {
                key: key.clone(),
                at: BlockAt::Admission,
                reached: CancellationToken::new(),
                release: Notify::new(),
            })
        })
        .collect();
    provider.resume_gates.extend(gates.iter().cloned());
    let reboot = encrypted_rig(original.snapshot_dir(false), keys[0].clone(), provider).await;
    reboot.registry.enable_restart_resumes();
    let registry = reboot.registry.clone();
    let sweep = tokio::spawn(async move { registry.recover_store_crash_orphans().await.unwrap() });
    let waiting = || gates.iter().filter(|gate| gate.reached.is_cancelled());
    broca_test_support::wait_until("every place is taken", || {
        let waiting = waiting().count();
        let taken = (waiting == MAX_OPENS).then_some(());
        std::future::ready(taken.ok_or(format!("{waiting} turns wait for their admission")))
    })
    .await;
    let opened = keys
        .iter()
        .filter(|key| reboot.registry.slot_state(key).is_some());
    assert_eq!(opened.count(), MAX_OPENS);

    let first = waiting().next().unwrap();
    first.release.notify_one();
    broca_test_support::wait_until("the last chat is opened", || {
        let all = waiting().count() == chats;
        std::future::ready(all.then_some(()).ok_or("it still waits".to_owned()))
    })
    .await;
    for gate in &gates {
        gate.release.notify_one();
    }
    let sweep = sweep.await.unwrap();
    assert!(sweep.failed.is_empty(), "{sweep:?}");
    assert_eq!(sweep.recovered, chats);
    reboot.stop().await;
}

async fn assert_independent_recovery(at: BlockAt) {
    let dir = scratch_dir();
    let mut keys = ["chat-1", "chat-2", "chat-3"]
        .map(|chat| BindIdentity::new(dir.join("project"), "restart-cut", chat));
    keys.sort_by_key(broca_core::session_addr);
    let [first, second, third] = keys;
    let mut original = encrypted_rig(
        dir,
        first.clone(),
        Cutting::new(3, Vec::new(), Vec::new()).on_seal(OnSeal::HandsOver),
    )
    .await;
    for key in [&first, &second, &third] {
        original.key = key.clone();
        original.send_and_hang(request("hello")).await;
    }
    original.stop().await;

    let gate = Arc::new(ResumeGate {
        key: first.clone(),
        at,
        reached: CancellationToken::new(),
        release: Notify::new(),
    });
    let answers = std::iter::repeat_with(whole_answer)
        .take(3)
        .flatten()
        .collect();
    let mut provider = Cutting::new(0, Vec::new(), answers);
    provider.resume_gates.push(gate.clone());
    let reboot = encrypted_rig(original.snapshot_dir(false), first.clone(), provider).await;
    reboot.registry.enable_restart_resumes();
    let runtime = reboot.registry.store_runtime().unwrap();
    let release_head: Option<std::sync::mpsc::Sender<()>> = match gate.at {
        BlockAt::Admission => None,
        #[cfg(feature = "test-clock")]
        BlockAt::StoredHead => Some(hold_recovery_head(&reboot, &first, gate.reached.clone())),
    };
    let registry = reboot.registry.clone();
    let logs = broca_test_support::LogCapture::new();
    let sweep = tokio::spawn(
        logs.scope_future(async move { registry.recover_store_crash_orphans().await.unwrap() }),
    );
    broca_test_support::wait_for(
        "first chat's recovery gate",
        gate.reached.cancelled(),
        || "the first encrypted chat did not reach the recovery gate".into(),
    )
    .await;

    broca_test_support::wait_until(
        "both other encrypted chats to complete while the first recovery is blocked",
        || async {
            for key in [&second, &third] {
                let view = runtime.current_view(key).await.unwrap().unwrap();
                let run = view.operations.run.as_ref().unwrap();
                if run.finished != Some(broca_protocol::RunFinishReason::Completed) {
                    return Err(format!(
                        "{}: paused={:?}, end={:?}",
                        key.session, run.paused, run.finished
                    ));
                }
            }
            Ok(())
        },
    )
    .await;
    assert_eq!(
        reboot.view().await.operations.run.as_ref().unwrap().paused,
        Some(broca_protocol::PauseReason::Restart)
    );

    if let Some(release_head) = release_head {
        release_head.send(()).unwrap();
    } else {
        gate.release.notify_one();
    }
    let sweep = broca_test_support::wait_for("restart recovery sweep", sweep, || {
        "the sweep did not finish after releasing the first chat".into()
    })
    .await
    .unwrap();
    assert!(sweep.failed.is_empty(), "{sweep:?}");
    assert_eq!(sweep.recovered, 3);
    reboot.ended().await;
    assert_eq!(reboot.provider.sent().len(), 3);
    let events = logs.events();
    for key in [&first, &second, &third] {
        let address = broca_core::session_addr(key);
        let mut recovery = events.iter().filter(|event| {
            event.level == tracing::Level::INFO
                && event.fields.get("session") == Some(&address)
                && event.message().starts_with("store session recovery ")
        });
        assert_eq!(
            recovery.next().unwrap().message(),
            "store session recovery started"
        );
        let finished = recovery.next().unwrap();
        assert_eq!(finished.message(), "store session recovery finished");
        assert_eq!(finished.fields["opened_for"], "run_paused_restart");
        assert_eq!(finished.fields["outcome"], "continued");
        assert!(finished.fields.contains_key("head_read_ms"));
        assert!(finished.fields.contains_key("resume_admission_ms"));
        assert!(finished.fields.contains_key("waited_on"));
        assert!(recovery.next().is_none());
    }
    reboot.stop().await;
}

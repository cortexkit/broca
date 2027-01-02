use super::*;
use broca_module::executor::{RunExecutor, StoreRunEnd, StoreRunJob, StoreRunMode};
use broca_protocol::{BindIdentity, PauseReason, RunFinishReason};
use broca_session_loop::Writer;
use broca_session_store::backend::{LocalBackend, SessionAddr};
use broca_session_store::head::SessionTriple;
use broca_session_store::keys::Cipher;
use broca_session_store::record::{Pause, Record, Resumed, RunEnd, RunStart};
use broca_session_store::session::Session;
use std::sync::atomic::{AtomicUsize, Ordering};

#[path = "first_keys_tests.rs"]
mod first_keys_tests;
#[path = "selection_tests.rs"]
mod selection_tests;

#[derive(Default)]
struct Continuing(AtomicUsize);

#[async_trait]
impl RunExecutor for Continuing {
    async fn execute_on_store(
        &self,
        mut job: StoreRunJob,
        _: tokio::sync::mpsc::Sender<broca_core::OutputEvent>,
    ) -> StoreRunEnd {
        assert_eq!(job.mode, StoreRunMode::Resume);
        self.0.fetch_add(1, Ordering::SeqCst);
        let reason = if job
            .control
            .cancel
            .as_ref()
            .is_some_and(|cancel| cancel.is_cancelled())
        {
            RunFinishReason::Cancelled
        } else {
            RunFinishReason::Completed
        };
        let run_id = job.writer.operations().run.as_ref().unwrap().run_id.clone();
        // Stand in for an admitted continuation, using the actor's real durable writer.
        job.writer
            .append(
                &[
                    Record::Resumed(Resumed {
                        run_id: run_id.clone(),
                        resumed_from_seq: 1,
                        messages: 0,
                        model_steps: 0,
                        tool_results: 0,
                        redone: vec![],
                        indeterminate: vec![],
                        terminal_batch: None,
                    }),
                    Record::RunEnd(RunEnd {
                        run_id,
                        reason,
                        usage: None,
                        ts_ms: None,
                        retries_used: 0,
                        interrupt_reason: None,
                        error: None,
                    }),
                ],
                true,
            )
            .await
            .unwrap();
        StoreRunEnd {
            parts: job.parts,
            result: Ok(broca_session_loop::run::Finished {
                sign_in: None,
                reason,
                usage: None,
                retries_used: 0,
                paused: None,
            }),
        }
    }
}

struct DelayedKey {
    requested: tokio::sync::Notify,
    release: tokio::sync::Notify,
}

#[async_trait]
impl DeploymentKeySource for DelayedKey {
    async fn list(&self) -> Result<broca_subc::vault::ScopedList, broca_subc::VaultError> {
        Ok(scoped_rows(false))
    }

    async fn read(&self, _: &str) -> broca_subc::VaultGet {
        self.requested.notify_one();
        self.release.notified().await;
        broca_subc::VaultGet::replied(Ok(broca_subc::VaultToken {
            token: "07".repeat(32),
            expires_at_ms: None,
            record_version: 1,
            project_id: None,
            account_id: None,
            resolved_credential_id: None,
            hosts: None,
            gateway: None,
        }))
    }
}

struct Rig {
    root: std::path::PathBuf,
    registry: broca_module::LineageRegistry,
    opener: Arc<broca_module::DefaultOpener<broca_core::FileLeaseStore>>,
    slot: Arc<StoreSlot>,
    executor: Arc<Continuing>,
}

impl Drop for Rig {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.root);
    }
}

impl Rig {
    async fn new(name: &str) -> Self {
        Self::with_slot(name, |root| {
            StoreSlot::awaiting_key(root, None).creating(Cipher::None)
        })
        .await
    }

    async fn with_slot(name: &str, slot: impl FnOnce(&std::path::Path) -> StoreSlot) -> Self {
        let root = broca_test_support::scratch_root()
            .join(format!("key-recovery-{name}-{}", std::process::id()));
        std::fs::create_dir_all(&root).unwrap();
        let executor = Arc::new(Continuing::default());
        let slot = Arc::new(slot(&root));
        let opener = Arc::new(broca_module::DefaultOpener::new(
            Arc::new(broca_core::FileLeaseStore::new(root.join("leases"))),
            executor.clone(),
            slot.clone(),
        ));
        let registry = broca_module::LineageRegistry::new(opener.clone());
        registry.enable_restart_resumes();
        let rig = Self {
            root,
            registry,
            opener,
            slot,
            executor,
        };
        rig.slot
            .open_without_key(&rig.loader(None).setup)
            .await
            .unwrap();
        rig
    }

    fn loader(&self, source: Option<Arc<dyn DeploymentKeySource>>) -> KeyLoader {
        KeyLoader {
            source,
            slot: self.slot.clone(),
            setup: StoreRuntimeSetup {
                outgoing_receipts: None,
                state_root: self.root.clone(),
                run_index: None,
                executor: self.executor.clone(),
                idle_ttl: Duration::from_secs(600),
                import_roots: None,
                omp_agent_folders: Default::default(),
                billing: None,
                run_events: None,
                send_states: None,
                part_folders: Vec::new(),
            },
            backoff: Backoff::default(),
        }
    }

    fn enable_retention(&self) {
        let leases = Arc::new(broca_core::FileLeaseStore::new(self.root.join("leases")));
        self.registry.set_retention_service(Arc::new(
            broca_module::retention::RetentionService::new(&self.root, leases).unwrap(),
        ));
    }

    async fn paused(&self, name: &str, cipher: Cipher) -> BindIdentity {
        self.paused_for(name, cipher, 0, false).await
    }

    async fn paused_for(
        &self,
        name: &str,
        cipher: Cipher,
        age_ms: u64,
        cancelled: bool,
    ) -> BindIdentity {
        let key = BindIdentity::new(self.root.join("project"), "recovery", name);
        let root = broca_records::session_storage::StorageClass::Ordinary.store_root(&self.root);
        let addr = SessionAddr(broca_core::session_addr(&key));
        broca_module::store_open::recovery::register_candidate(&root, &addr).unwrap();
        let mut session = Session::create(
            LocalBackend::new(root),
            addr,
            SessionTriple {
                project_root: key.project_root.display().to_string(),
                harness: key.harness.clone(),
                session: key.session.clone(),
            },
            &DeploymentKey::new(1, &[7; 32]).creating(cipher),
            false,
        )
        .await
        .unwrap();
        let run_id = format!("run-{name}");
        session
            .append(
                &[
                    Record::RunStart(Box::new(RunStart {
                        run_id: run_id.clone(),
                        model: broca_protocol::request::ModelHandle::new("stub", "model"),
                        setup: vec![],
                        renderer_version: 1,
                        submission_id: None,
                        send_id: None,
                        request_identity_digest: None,
                        ts_ms: None,
                        written_at_ms: None,
                        session_class: None,
                        retention_secs: None,
                        title: None,
                        context_limit: None,
                        service_tier: None,
                        route_decision_id: None,
                        compaction_plan_version: None,
                        auth_selection: None,
                        run_choices: None,
                        origin: None,
                        principal: None,
                        scope: None,
                        hooks: None,
                        keep_warm: None,
                        on_restart: Some(serde_json::json!("resume")),
                        seeded: None,
                        refusal_schedule: None,
                        imported_ids: None,
                        render_identity: None,
                        model_follow: None,
                        refuse_spend_limit: None,
                        message_marks: None,
                        named_speaker: None,
                        kept_notice: None,
                    })),
                    Record::Pause(Pause {
                        run_id: run_id.clone(),
                        reason: PauseReason::Restart,
                        ts_ms: Some(broca_core::clock::epoch_millis().unwrap() - age_ms),
                        error: None,
                        account_limit: None,
                        spend_limit: None,
                        unsettled: None,
                        routing_admission: None,
                    }),
                ],
                true,
            )
            .await
            .unwrap();
        if cancelled {
            session
                .append(
                    &[Record::CancelRequest(
                        broca_session_store::record::CancelRequest {
                            run_id,
                            at: broca_session_store::record::CancelPoint::Now,
                            reason: None,
                        },
                    )],
                    true,
                )
                .await
                .unwrap();
        }
        key
    }

    async fn assert_continued_once(&self, key: &BindIdentity) {
        let view = self
            .registry
            .store_runtime()
            .unwrap()
            .current_view(key)
            .await
            .unwrap()
            .unwrap();
        let records = view.records_from(0).await.unwrap();
        let run_id = format!("run-{}", key.session);
        assert_eq!(
            records
                .iter()
                .filter(|(_, record)| matches!(record,
            Record::Resumed(resume) if resume.run_id == run_id))
                .count(),
            1
        );
    }
}

#[tokio::test]
async fn encrypted_startup_sweep_defers_without_failures() {
    let rig = Rig::new("deferred").await;
    rig.paused("untouched", Cipher::XChaCha20Poly1305).await;
    let sweep = rig.registry.recover_store_crash_orphans().await.unwrap();
    eprintln!(
        "startup restart sweep continued {} runs; {sweep:?}",
        rig.executor.0.load(Ordering::SeqCst)
    );
    assert_eq!(rig.executor.0.load(Ordering::SeqCst), 0);
    assert!(
        sweep.failed.is_empty(),
        "key readiness is not a failure: {sweep:?}"
    );
    assert_eq!(sweep.deferred, 1);
    assert!(rig.registry.stop_and_seal().await);
}

/// Boot recovery of held calls opens registered sessions before the key loads. An encrypted one
/// is refused with the error `is_key_unavailable` recognises, so the recovery defers it to the key
/// loader instead of warning that it could not be opened.
#[tokio::test]
async fn a_registered_session_opened_before_the_key_reads_as_waiting_for_it() {
    let rig = Rig::new("registered").await;
    let encrypted = rig.paused("encrypted", Cipher::XChaCha20Poly1305).await;
    let (opened, failed) = rig
        .registry
        .open_registered_sessions(vec![encrypted.clone()], 2)
        .await;
    assert_eq!(opened, 0);
    assert_eq!(failed.len(), 1);
    assert!(
        broca_module::store_open::is_key_unavailable(&failed[0].1),
        "{:?}",
        failed[0].1
    );
    assert!(!broca_module::store_open::is_key_unavailable(
        &broca_module::registry::OpenError::UnknownSession
    ));
    assert_eq!(rig.slot.take_refused(), vec![encrypted]);
    assert!(rig.registry.stop_and_seal().await);
}

#[tokio::test]
async fn delayed_key_continues_all_restart_candidates_once_and_logs_each_run() {
    let rig = Rig::new("delayed").await;
    let untouched = rig.paused("untouched", Cipher::XChaCha20Poly1305).await;
    let refused = rig.paused("refused", Cipher::XChaCha20Poly1305).await;
    assert!(rig.registry.actor_for(&refused).await.is_err());
    let logs = broca_test_support::LogCapture::observe(|event| {
        matches!(event.target, "lifecycle" | "session_storage")
    });
    let source = Arc::new(DelayedKey {
        requested: Default::default(),
        release: Default::default(),
    });
    let loader = tokio::spawn(rig.loader(Some(source.clone())).run(rig.registry.clone()));
    tokio::time::timeout(
        broca_test_support::EVENT_HANG_GUARD,
        source.requested.notified(),
    )
    .await
    .unwrap();
    assert!(!rig.slot.key_loaded());
    assert_eq!(rig.executor.0.load(Ordering::SeqCst), 0);
    // The key is read beside the first pass, not after it, so the pass may still be running
    // when the key is asked for; it defers both encrypted sessions either way.
    tokio::time::timeout(broca_test_support::EVENT_HANG_GUARD, async {
        while !logs.events().iter().any(|event| {
            event.message() == "store restart resume candidate sweep complete"
                && event.fields.get("deferred").map(String::as_str) == Some("2")
                && event.fields.get("failed").map(String::as_str) == Some("0")
        }) {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the first pass deferred both encrypted sessions");
    source.release.notify_one();
    broca_test_support::wait_until("the key loader to reopen refused sessions", || async {
        logs.events()
            .iter()
            .any(|event| event.message().starts_with("retried sessions refused"))
            .then_some(())
            .ok_or_else(|| "the loader has not reopened refused sessions".into())
    })
    .await;
    assert!(rig.slot.key_loaded());
    assert_eq!(rig.executor.0.load(Ordering::SeqCst), 2);
    // A refused-session reopen and another caller open must reuse the recovered actors.
    let (opened, failed) = rig
        .registry
        .open_registered_sessions(vec![refused.clone(), untouched.clone()], 2)
        .await;
    assert_eq!(opened, 2);
    assert!(failed.is_empty(), "{failed:?}");
    assert!(logs.events().iter().any(|event| event
        .message()
        .starts_with("retried sessions refused")
        && event.fields.get("opened").map(String::as_str) == Some("1")));
    for key in [&untouched, &refused] {
        rig.assert_continued_once(key).await;
        let address = broca_core::session_addr(key);
        let run_id = format!("run-{}", key.session);
        assert_eq!(
            logs.events()
                .iter()
                .filter(|event| event.level == tracing::Level::INFO
                    && event.fields.get("session") == Some(&address)
                    && event.fields.get("run_id") == Some(&run_id)
                    && event.fields.get("outcome").map(String::as_str) == Some("continued"))
                .count(),
            1
        );
    }
    assert_eq!(rig.executor.0.load(Ordering::SeqCst), 2);
    assert!(!logs.events().iter().any(|event| event
        .fields
        .values()
        .any(|value| value.contains("Head(NotLoaded)"))));
    assert!(logs.events().iter().any(|event| event.message()
        == "store restart resume candidate sweep complete"
        && event.fields.get("deferred").map(String::as_str) == Some("0")
        && event.fields.get("recovered").map(String::as_str) == Some("2")));
    assert!(rig.registry.stop_and_seal().await);
    loader.await.unwrap();
}

#[tokio::test]
async fn plain_restart_candidates_continue_without_a_key_source() {
    let rig = Rig::new("plain").await;
    let key = rig.paused("plain", Cipher::None).await;
    rig.loader(None).run(rig.registry.clone()).await;
    assert!(!rig.slot.key_loaded());
    assert_eq!(rig.executor.0.load(Ordering::SeqCst), 1);
    rig.assert_continued_once(&key).await;
    assert!(rig.registry.stop_and_seal().await);
}

/// Which sessions need another session's messages is known once every durable head was read: at
/// once in a store without encrypted sessions, else when their key has loaded.
#[tokio::test]
async fn a_start_reads_what_the_sessions_need_once_their_key_has_loaded() {
    let plain = Rig::new("names-plain").await;
    plain.loader(None).run(plain.registry.clone()).await;
    assert!(plain.root.join("part-names").is_dir());

    let rig = Rig::new("names-encrypted").await;
    let key = BindIdentity::new(rig.root.join("project"), "recovery", "encrypted");
    Session::create(
        LocalBackend::new(StorageClass::Durable.store_root(&rig.root)),
        SessionAddr(broca_core::session_addr(&key)),
        SessionTriple {
            project_root: key.project_root.display().to_string(),
            harness: key.harness,
            session: key.session,
        },
        &DeploymentKey::new(1, &[7; 32]).creating(Cipher::XChaCha20Poly1305),
        false,
    )
    .await
    .unwrap()
    .close()
    .await
    .unwrap();
    let logs = broca_test_support::LogCapture::observe(|event| event.target == "lifecycle");
    let source = Arc::new(DelayedKey {
        requested: Default::default(),
        release: Default::default(),
    });
    let loader = tokio::spawn(rig.loader(Some(source.clone())).run(rig.registry.clone()));
    broca_test_support::wait_until("the first pass to wait for the key", || async {
        logs.events()
            .iter()
            .any(|event| {
                event
                    .message()
                    .contains("read once their deployment key loads")
                    && event.fields.get("waiting").map(String::as_str) == Some("1")
            })
            .then_some(())
            .ok_or_else(|| "no head was found to wait for its key".into())
    })
    .await;
    assert!(!rig.root.join("part-names").exists());
    source.release.notify_one();
    broca_test_support::wait_until("the heads to be read", || async {
        rig.root
            .join("part-names")
            .is_dir()
            .then_some(())
            .ok_or_else(|| "the names aren't complete".into())
    })
    .await;
    assert!(rig.registry.stop_and_seal().await);
    loader.await.unwrap();
}

// Seed a released session with no work left, so the retention pass deletes it immediately.
async fn released_recovery_candidate(rig: &Rig) -> (SessionAddr, std::path::PathBuf) {
    rig.enable_retention();
    // Finish the initial inventory so the next boot reads the registrations, not just heads.
    rig.registry.recover_store_crash_orphans().await.unwrap();
    let key = BindIdentity::new(rig.root.join("project"), "recovery", "released");
    let addr = SessionAddr(broca_core::session_addr(&key));
    let root = StorageClass::Ephemeral.store_root(&rig.root);
    let mut session = Session::create(
        LocalBackend::new(&root),
        addr.clone(),
        SessionTriple {
            project_root: key.project_root.display().to_string(),
            harness: key.harness,
            session: key.session,
        },
        &DeploymentKey::new(1, &[7; 32]).creating(Cipher::None),
        false,
    )
    .await
    .unwrap();
    session
        .append(
            &[Record::Retention(broca_session_store::record::Retention {
                event: broca_session_store::record::RetentionEvent::Released,
                at_ms: 1,
                policy: None,
            })],
            true,
        )
        .await
        .unwrap();
    session.close().await.unwrap();
    broca_module::store_open::recovery::register_candidate(&root, &addr).unwrap();
    (addr, root)
}

#[tokio::test]
async fn retention_unlinks_a_deleted_sessions_recovery_candidate() {
    let rig = Rig::new("retention-unlinks").await;
    let (addr, root) = released_recovery_candidate(&rig).await;
    let candidate = root.join("recovery-candidates").join(&addr.0);
    assert!(candidate.is_file());
    assert_eq!(rig.registry.sweep_once(2).await.unwrap(), 1);
    assert!(!candidate.exists(), "retention left the recovery marker");
}

#[tokio::test]
async fn startup_retires_a_deleted_candidate_and_recovers_a_live_one() {
    let rig = Rig::new("startup-unlinks").await;
    let (addr, root) = released_recovery_candidate(&rig).await;
    assert_eq!(rig.registry.sweep_once(2).await.unwrap(), 1);
    // Reproduce a deletion left by an older process, or a crash before the marker's unlink.
    broca_module::store_open::recovery::register_candidate(&root, &addr).unwrap();
    let candidate = root.join("recovery-candidates").join(&addr.0);
    let live = rig.paused("live", Cipher::None).await;
    let logs = broca_test_support::LogCapture::new();
    assert!(matches!(
        logs.scope_future(recover_sessions(&rig.registry, None))
            .await,
        Left::Nothing
    ));
    assert!(!candidate.exists(), "the sweep left the recovery marker");
    assert!(root.join("expired").join(&addr.0).is_dir());
    assert!(matches!(
        logs.scope_future(recover_sessions(&rig.registry, None))
            .await,
        Left::Nothing
    ));
    assert!(!logs.events().iter().any(|event| {
        event.target == "lifecycle" && event.message() == "could not recover a store session"
    }));
    assert!(rig.registry.stop_and_seal().await);
    rig.assert_continued_once(&live).await;
    assert_eq!(rig.executor.0.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn startup_keeps_candidates_without_proof_of_deletion() {
    let rig = Rig::new("startup-unproven").await;
    let (addr, root) = released_recovery_candidate(&rig).await;
    assert_eq!(rig.registry.sweep_once(2).await.unwrap(), 1);
    let live = rig.paused("released", Cipher::None).await;
    assert_eq!(broca_core::session_addr(&live), addr.0);
    let no_expiry = SessionAddr("0102030405060708".into());
    for candidate in [&addr, &no_expiry] {
        broca_module::store_open::recovery::register_candidate(&root, candidate).unwrap();
    }

    let sweep = rig.registry.recover_store_crash_orphans().await.unwrap();
    for candidate in [&addr, &no_expiry] {
        assert!(root
            .join("recovery-candidates")
            .join(&candidate.0)
            .is_file());
        assert!(sweep
            .failed
            .contains(&format!("{}: head disappeared", candidate.0)));
    }
    assert_eq!(
        sweep.recovered, 1,
        "the other root still has a live session"
    );
    assert!(rig.registry.stop_and_seal().await);
}

#[tokio::test]
async fn startup_rechecks_an_encrypted_deletion_after_the_key_loads() {
    use broca_session_store::codec::Id128;
    use broca_session_store::expired::{self, Marker};

    let rig = Rig::new("startup-encrypted-deletion").await;
    rig.enable_retention();
    rig.registry.recover_store_crash_orphans().await.unwrap();
    let key = BindIdentity::new(rig.root.join("project"), "recovery", "encrypted-deletion");
    let addr = SessionAddr(broca_core::session_addr(&key));
    let class = StorageClass::Ephemeral;
    let root = class.store_root(&rig.root);
    let deployment = DeploymentKey::new(1, &[7; 32]);
    expired::write(
        &root,
        &addr,
        &Id128([7; 16]),
        Marker {
            format: 1,
            triple: SessionTriple {
                project_root: key.project_root.display().to_string(),
                harness: key.harness,
                session: key.session,
            },
            expired_at_ms: 1,
            seq: 0,
            next_tag: 1,
            next_notice_seq: 1,
            runs: Vec::new(),
            history_version: None,
            policy_deleted: Some(true),
            deleted_at_ms: None,
        },
        Cipher::XChaCha20Poly1305,
        &deployment,
    )
    .unwrap();
    broca_module::store_open::recovery::register_candidate(&root, &addr).unwrap();
    let candidate = root.join("recovery-candidates").join(&addr.0);

    let first = rig.registry.recover_store_crash_orphans().await.unwrap();
    assert_eq!(first.failed, [format!("{}: head disappeared", addr.0)]);
    assert_eq!(first.deferred, 1);
    assert_eq!(first.unfinished, [(class, addr)]);
    assert!(candidate.is_file());

    rig.slot
        .load(&rig.loader(None).setup, deployment)
        .await
        .unwrap();
    let second = rig
        .registry
        .recover_store_sessions_left(&first.unfinished)
        .await
        .unwrap();
    assert!(second.failed.is_empty(), "{second:?}");
    assert_eq!(second.retired, 1);
    assert!(!candidate.exists());
    assert!(rig.registry.stop_and_seal().await);
}

/// Every restart's first pass reads every head of the durable class, plain ones included, and
/// defers the encrypted ones. The pass after the key loads reads only those it deferred: the
/// plain ones are done, and reading their heads and views again finds nothing new.
#[tokio::test]
async fn the_pass_after_the_key_loads_reads_only_the_sessions_the_first_pass_left() {
    let rig = Rig::new("second-pass").await;
    let idle = BindIdentity::new(rig.root.join("project"), "recovery", "idle-durable");
    let durable = StorageClass::Durable.store_root(&rig.root);
    std::fs::create_dir_all(&durable).unwrap();
    Session::create(
        LocalBackend::new(durable),
        SessionAddr(broca_core::session_addr(&idle)),
        SessionTriple {
            project_root: idle.project_root.display().to_string(),
            harness: idle.harness.clone(),
            session: idle.session.clone(),
        },
        &DeploymentKey::new(1, &[7; 32]).creating(Cipher::None),
        false,
    )
    .await
    .unwrap();
    let locked = rig.paused("locked", Cipher::XChaCha20Poly1305).await;
    // Any process's sweep reaches this observer; the loader's own scope below sees only its
    // second pass, which runs inside the loader's task (the first runs in a task of its own).
    let observed = broca_test_support::LogCapture::observe(|event| event.target == "lifecycle");
    let scoped = broca_test_support::LogCapture::new();
    let source = Arc::new(DelayedKey {
        requested: Default::default(),
        release: Default::default(),
    });
    let loader = tokio::spawn(
        scoped.scope_future(rig.loader(Some(source.clone())).run(rig.registry.clone())),
    );
    let sweeps = |logs: &broca_test_support::LogCapture| {
        logs.events()
            .iter()
            .filter(|event| event.message() == "store restart resume candidate sweep complete")
            .map(|event| {
                (
                    event.fields.get("inspected").cloned().unwrap_or_default(),
                    event.fields.get("deferred").cloned().unwrap_or_default(),
                )
            })
            .collect::<Vec<_>>()
    };
    let first = ("1".to_owned(), "1".to_owned());
    tokio::time::timeout(broca_test_support::EVENT_HANG_GUARD, async {
        while !sweeps(&observed).contains(&first) {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the first pass read the plain head and deferred the encrypted one");
    source.release.notify_one();
    broca_test_support::wait_until("the recovery sweep after the key loads", || async {
        (!sweeps(&scoped).is_empty())
            .then_some(())
            .ok_or_else(|| "no recovery sweep".into())
    })
    .await;
    assert!(rig.slot.key_loaded());
    rig.assert_continued_once(&locked).await;
    assert_eq!(
        sweeps(&scoped),
        [("1".to_owned(), "0".to_owned())],
        "the pass after the key loaded read a session the first pass had finished"
    );
    assert!(rig.registry.stop_and_seal().await);
    loader.await.unwrap();
}

#[tokio::test]
async fn expired_and_cancelled_restart_candidates_log_their_terminal_outcome() {
    for (name, cancelled, outcome) in [
        ("expired", false, "interrupted"),
        ("cancelled", true, "cancelled"),
    ] {
        let rig = Rig::new(name).await;
        let key = rig
            .paused_for(name, Cipher::None, 15 * 24 * 60 * 60 * 1000, cancelled)
            .await;
        let logs = broca_test_support::LogCapture::observe(|event| event.target == "lifecycle");
        rig.loader(None).run(rig.registry.clone()).await;
        let address = broca_core::session_addr(&key);
        let run_id = format!("run-{name}");
        let outcomes: Vec<_> = logs
            .events()
            .into_iter()
            .filter(|event| {
                event.fields.get("session") == Some(&address)
                    && event.fields.get("run_id") == Some(&run_id)
                    && event.fields.contains_key("outcome")
            })
            .collect();
        assert_eq!(outcomes.len(), 1, "{outcomes:?}");
        assert_eq!(outcomes[0].level, tracing::Level::INFO);
        assert_eq!(outcomes[0].fields["outcome"], outcome);
        if !cancelled {
            assert_eq!(outcomes[0].fields["code"], "restart_resume_expired");
            assert_eq!(rig.executor.0.load(Ordering::SeqCst), 0);
        }
        assert!(rig.registry.stop_and_seal().await);
    }
}

#[tokio::test]
async fn stopping_before_key_load_leaves_candidates_deferred_and_logs_once() {
    let rig = Rig::new("stopping").await;
    rig.paused("stopping", Cipher::XChaCha20Poly1305).await;
    let logs = broca_test_support::LogCapture::observe(|event| event.target == "lifecycle");
    let source = Arc::new(DelayedKey {
        requested: Default::default(),
        release: Default::default(),
    });
    let loader = tokio::spawn(rig.loader(Some(source.clone())).run(rig.registry.clone()));
    tokio::time::timeout(
        broca_test_support::EVENT_HANG_GUARD,
        source.requested.notified(),
    )
    .await
    .unwrap();
    assert!(rig.registry.stop_and_seal().await);
    tokio::time::timeout(broca_test_support::EVENT_HANG_GUARD, loader)
        .await
        .unwrap()
        .unwrap();
    assert!(!rig.slot.key_loaded());
    assert_eq!(rig.executor.0.load(Ordering::SeqCst), 0);
    assert_eq!(
        logs.events()
            .iter()
            .filter(|event| event
                .message()
                .starts_with("store recovery deferred until next startup:"))
            .count(),
        1
    );
    assert!(rig.registry.stop_and_seal().await);
}

struct GrantedLater {
    attempts: AtomicUsize,
}

fn scoped_rows(read: bool) -> broca_subc::vault::ScopedList {
    serde_json::from_value(serde_json::json!({
        "credentials": [{
            "id": "opaque:broca-deployment:1", "categories": [], "type": "opaque",
            "serves": [], "state": "active", "record_version": 1,
            "operations": ["read"]
        }, {
            "id": "opaque:broca-deployment:9", "categories": [], "type": "opaque",
            "serves": [], "state": "active", "record_version": 1,
            "operations": [if read { "read" } else { "status" }]
        }],
        "grants": 2, "grant_tuples": [], "view": if read { "new" } else { "old" }
    }))
    .unwrap()
}

#[async_trait]
impl DeploymentKeySource for GrantedLater {
    async fn read(&self, id: &str) -> broca_subc::VaultGet {
        let byte = match id {
            "opaque:broca-deployment:1" => "07",
            "opaque:broca-deployment:9" if self.attempts.fetch_add(1, Ordering::SeqCst) != 0 => {
                "09"
            }
            _ => return broca_subc::VaultGet::replied(Err(broca_subc::VaultError::NotFound)),
        };
        broca_subc::VaultGet::replied(Ok(broca_subc::VaultToken {
            token: byte.repeat(32),
            expires_at_ms: None,
            record_version: 1,
            project_id: None,
            account_id: None,
            resolved_credential_id: None,
            hosts: None,
            gateway: None,
        }))
    }
}

#[tokio::test]
async fn a_scoped_refresh_loads_a_newly_granted_session_key_without_restart() {
    use crate::account_routing::ListingCache;
    use broca_module::store_open::{is_key_unavailable, triple};
    let rig = Rig::new("late-scoped-grant").await;
    let key = BindIdentity::new(rig.root.join("project"), "runner", "from-other-computer");
    let addr = SessionAddr(broca_core::session_addr(&key));
    Session::create(
        LocalBackend::new(StorageClass::Ordinary.store_root(&rig.root)),
        addr,
        triple(&key),
        &DeploymentKey::new(9, &[9; 32]),
        false,
    )
    .await
    .unwrap();
    let listing = Arc::new(ListingCache::default());
    listing.store(scoped_rows(false));
    let source = Arc::new(GrantedLater {
        attempts: AtomicUsize::new(0),
    });
    let mut loader = rig.loader(Some(source.clone()));
    loader.backoff = Backoff {
        first: Duration::from_millis(10),
        max: Duration::from_millis(20),
    };
    let loading =
        tokio::spawn(loader.run_following(rig.registry.clone(), listing.clone(), || async {}));
    broca_test_support::wait_until("the first granted key to load", || async {
        rig.slot
            .key_loaded()
            .then_some(())
            .ok_or_else(|| "first granted key not loaded".into())
    })
    .await;
    let error = rig
        .registry
        .actor_for(&key)
        .await
        .err()
        .expect("an ungranted key cannot open its session");
    assert!(is_key_unavailable(&error), "{error:?}");
    assert_eq!(
        source.attempts.load(Ordering::SeqCst),
        0,
        "a row without read is not fetched"
    );
    listing.store(scoped_rows(true));
    broca_test_support::wait_until("the session to open after a listing refresh", || async {
        rig.registry
            .actor_for(&key)
            .await
            .map(drop)
            .map_err(|e| e.to_string())
    })
    .await;
    assert!(
        source.attempts.load(Ordering::SeqCst) >= 2,
        "the first scoped read is retried"
    );
    rig.registry.begin_stop();
    tokio::time::timeout(broca_test_support::EVENT_HANG_GUARD, loading)
        .await
        .unwrap()
        .unwrap();
}

/// Counts its listings; each answers `scoped_rows(true)`.
struct CountedListing {
    lists: AtomicUsize,
}

#[async_trait]
impl DeploymentKeySource for CountedListing {
    async fn read(&self, _id: &str) -> broca_subc::VaultGet {
        broca_subc::VaultGet::replied(Err(broca_subc::VaultError::NotFound))
    }

    async fn list(&self) -> Result<broca_subc::vault::ScopedList, broca_subc::VaultError> {
        self.lists.fetch_add(1, Ordering::SeqCst);
        Ok(scoped_rows(true))
    }
}

/// A vault that is locked until `open` has a permit.
struct LockedAtFirst {
    lists: AtomicUsize,
    open: tokio::sync::Semaphore,
}

#[async_trait]
impl DeploymentKeySource for LockedAtFirst {
    async fn read(&self, _id: &str) -> broca_subc::VaultGet {
        broca_subc::VaultGet::replied(Err(broca_subc::VaultError::NotFound))
    }

    async fn list(&self) -> Result<broca_subc::vault::ScopedList, broca_subc::VaultError> {
        self.lists.fetch_add(1, Ordering::SeqCst);
        if self.open.available_permits() == 0 {
            return Err(broca_subc::VaultError::VaultLocked);
        }
        Ok(scoped_rows(true))
    }

    async fn unlocked(&self) {
        drop(self.open.acquire().await);
    }
}

/// The listing is read again when the vault opens, not when the wait after its last refusal ends.
#[tokio::test]
async fn an_opened_vault_is_listed_without_waiting_out_the_backoff() {
    use crate::account_routing::ListingCache;
    let rig = Rig::new("vault-opens").await;
    let listing = Arc::new(ListingCache::default());
    let source = Arc::new(LockedAtFirst {
        lists: AtomicUsize::new(0),
        open: tokio::sync::Semaphore::new(0),
    });
    let mut loader = rig.loader(Some(source.clone()));
    // Longer than the test may take, so only the opening can end this wait.
    loader.backoff = Backoff {
        first: Duration::from_secs(60 * 60),
        max: Duration::from_secs(60 * 60),
    };
    let loading =
        tokio::spawn(loader.run_following(rig.registry.clone(), listing.clone(), || async {}));
    broca_test_support::wait_until("the refused listing", || async {
        rig.slot
            .vault_locked()
            .then_some(())
            .ok_or_else(|| "not refused yet".into())
    })
    .await;
    source.open.add_permits(1);
    broca_test_support::wait_until("the listing of the opened vault", || async {
        listing
            .get()
            .map(drop)
            .ok_or_else(|| format!("{} listings", source.lists.load(Ordering::SeqCst)))
    })
    .await;
    assert_eq!(source.lists.load(Ordering::SeqCst), 2);
    rig.registry.begin_stop();
    tokio::time::timeout(broca_test_support::EVENT_HANG_GUARD, loading)
        .await
        .unwrap()
        .unwrap();
}

/// The vault's watch never lists by itself: an invalidation wakes this one refresher, a burst
/// of them costs one listing, and the refresher does not wait out its timer for it.
#[tokio::test]
async fn charge_basis_invalidations_wake_the_one_refresher_and_coalesce() {
    use crate::account_routing::ListingCache;
    let rig = Rig::new("basis-wakes-refresher").await;
    let listing = Arc::new(ListingCache::default());
    let source = Arc::new(CountedListing {
        lists: AtomicUsize::new(0),
    });
    let loading = tokio::spawn(rig.loader(Some(source.clone())).run_following(
        rig.registry.clone(),
        listing.clone(),
        || async {},
    ));
    let lists = || source.lists.load(Ordering::SeqCst);
    broca_test_support::wait_until("the first listing", || async {
        (lists() == 1 && listing.get().is_some())
            .then_some(())
            .ok_or_else(|| format!("{} listings", lists()))
    })
    .await;
    assert!(
        !listing.refresh_due_in().is_zero(),
        "the next one is on its timer"
    );
    listing.invalidate_charge_basis();
    listing.invalidate_charge_basis();
    listing.invalidate_charge_basis();
    broca_test_support::wait_until("one listing for the burst", || async {
        (lists() == 2 && !listing.refresh_due_in().is_zero())
            .then_some(())
            .ok_or_else(|| format!("{} listings", lists()))
    })
    .await;
    for _ in 0..100 {
        tokio::task::yield_now().await;
    }
    assert_eq!(lists(), 2, "the burst coalesced into one listing");
    rig.registry.begin_stop();
    tokio::time::timeout(broca_test_support::EVENT_HANG_GUARD, loading)
        .await
        .unwrap()
        .unwrap();
}

/// A wake ends the refresher's wait: the listing from before the sleep is read again once, not
/// after the rest of its 45 seconds.
#[cfg(feature = "test-clock")]
#[tokio::test]
async fn a_wake_reads_the_listing_again_once() {
    use crate::account_routing::ListingCache;
    let rig = Rig::new("wake-refreshes-listing").await;
    let listing = Arc::new(ListingCache::default());
    let source = Arc::new(CountedListing {
        lists: AtomicUsize::new(0),
    });
    let watcher = tokio::spawn(broca_core::clock::watch_for_wakes());
    let loading = tokio::spawn(rig.loader(Some(source.clone())).run_following(
        rig.registry.clone(),
        listing.clone(),
        || async {},
    ));
    let lists = || source.lists.load(Ordering::SeqCst);
    let listed = |count: usize| {
        let ready = lists() == count && !listing.refresh_due_in().is_zero();
        ready
            .then_some(())
            .ok_or_else(|| format!("{} listings", lists()))
    };
    broca_test_support::wait_until("the first listing", || async { listed(1) }).await;
    broca_core::clock::pretend_sleep(Duration::from_secs(8 * 60 * 60));
    broca_test_support::wait_until("the listing after the wake", || async { listed(2) }).await;
    for _ in 0..100 {
        tokio::task::yield_now().await;
    }
    assert_eq!(lists(), 2, "one listing for the wake");
    watcher.abort();
    rig.registry.begin_stop();
    tokio::time::timeout(broca_test_support::EVENT_HANG_GUARD, loading)
        .await
        .unwrap()
        .unwrap();
}

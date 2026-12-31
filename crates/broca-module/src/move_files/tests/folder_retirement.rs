use super::*;
use crate::cut_state::CutStore;
use crate::store_head::{
    folder_claim::retirement::{test_hooks::before_next_write, Write},
    folder_observation::hold_test_ticket,
};
use crate::store_open::{triple, StoreRuntimeSetup, StoreSlot};
use broca_protocol::{BindPrincipal, SessionScope};
use broca_records::session_storage::StorageClass;
use broca_session_store::{
    backend::{LocalBackend, SessionAddr},
    head::{self, Residence},
    keys::{Cipher, DeploymentKey},
    session::{moves, Session},
};
use broca_store::{
    session_folder::{
        FolderHistory, FolderIdentity, FolderRead, FolderRecord, FolderStamp, FolderUpdate,
        FolderWrite,
    },
    SqliteStore,
};
use broca_test_support::EVENT_HANG_GUARD;

struct NoRuns;

#[async_trait::async_trait]
impl crate::executor::RunExecutor for NoRuns {}

/// Delivers authenticated synthetic exports; the real cut still owns all checks and writes.
struct Streams {
    exports: Vec<(BindIdentity, Vec<u8>)>,
    before_activate: Mutex<Option<Box<dyn FnOnce() + Send>>>,
}

#[async_trait::async_trait]
impl MoveDriver for Streams {
    async fn cache_store_stream(
        &self,
        _: &str,
        _: &PlannedSession,
        op: Op,
    ) -> Result<(), ErrorBody> {
        if op == Op::Activate {
            let probe = self.before_activate.lock().unwrap().take();
            if let Some(probe) = probe {
                probe();
            }
        }
        Ok(())
    }

    async fn verify_store(&self, _: &PlannedSession, _: &Path) -> Result<(), ErrorBody> {
        Ok(())
    }

    async fn plan(
        &self,
        _: &str,
        _: &Refs,
        _: Option<&Refs>,
        _: Op,
    ) -> Result<MovePlans, ErrorBody> {
        Ok(self
            .exports
            .iter()
            .map(|(bind, bytes)| {
                let mut plan = session_plan(bind);
                plan.end_offset = bytes.len() as u64;
                plan.digest = move_fence::digest(bytes);
                plan.sealed_digest = Some(plan.digest.clone());
                plan.bytes = bytes.clone();
                plan
            })
            .collect::<Vec<_>>()
            .into())
    }

    async fn export(&self, _: &str, _: &[u8]) -> Result<(), ErrorBody> {
        Ok(())
    }

    fn reply(
        &self,
        _: Op,
        _: &[PlannedSession],
        _: &[MoveObservation],
    ) -> Result<Value, ErrorBody> {
        Ok(json!({}))
    }
}

fn deployment() -> DeploymentKey {
    DeploymentKey::new(1, &[7; 32])
}

struct Rig {
    root: PathBuf,
    index: Arc<SqliteStore>,
    artifacts: FileCutArtifacts,
    sessions: Vec<BindIdentity>,
}

impl Rig {
    async fn new(root: PathBuf, streams: Arc<Streams>) -> Self {
        std::fs::create_dir_all(&root).unwrap();
        let index = Arc::new(SqliteStore::open(root.join("run-index.db")).unwrap());
        let runtime = StoreRuntimeSetup {
            outgoing_receipts: None,
            state_root: root.clone(),
            run_index: Some(index.clone()),
            executor: Arc::new(NoRuns),
            idle_ttl: std::time::Duration::from_secs(60),
            import_roots: None,
            omp_agent_folders: Default::default(),
            billing: None,
            run_events: None,
            send_states: None,
            part_folders: Vec::new(),
        }
        .open(deployment())
        .await
        .unwrap();
        let registry = LineageRegistry::new(Arc::new(NoActors(Arc::new(StoreSlot::loaded(
            Arc::new(runtime),
        )))));
        let sessions = streams
            .exports
            .iter()
            .map(|(bind, _)| bind.clone())
            .collect();
        let artifacts = FileCutArtifacts::new(root.clone(), registry, Arc::new(NoIndex), streams);
        Self {
            root,
            index,
            artifacts,
            sessions,
        }
    }

    fn params(&self) -> Value {
        json!({"cutId": CUT, "refs": self.sessions.iter().map(session_ref).collect::<Vec<_>>()})
    }

    async fn call(&self, op: &str) -> Result<Value, ErrorBody> {
        let mut params = self.params();
        if op == "release" {
            params["holder"] = json!("receiver");
        }
        CutStore::new(&self.root)
            .execute(
                "reserved:entorhinal",
                &format!("agent_data.{op}"),
                &params,
                &self.artifacts,
            )
            .await
    }

    fn identity(&self, chat: usize) -> FolderIdentity {
        FolderIdentity {
            bind: self.sessions[chat].clone(),
            class: StorageClass::Ephemeral,
            session_id: [1; 16],
            incarnation: [2; 16],
            scope: SessionScope {
                owner: BindPrincipal::Reserved {
                    module_id: "synthetic-owner".into(),
                },
                scope_ref: "synthetic-scope".into(),
                scope_epoch: 7,
                flow_id: None,
                sender: None,
                agent_id: None,
                run_id: None,
                agent_id_frozen: false,
            },
        }
    }

    fn plant(&self, chat: usize) -> FolderIdentity {
        let identity = self.identity(chat);
        let written = self
            .index
            .compare_replace_folder_observation(
                &identity,
                None,
                FolderUpdate {
                    minimum_epoch: 2,
                    stamp: Some(FolderStamp {
                        epoch: 17,
                        head: true,
                        workdir: Some(broca_test_support::absent_folder("synthetic-folder")),
                        usable: true,
                    }),
                    heard_folder: true,
                },
            )
            .unwrap();
        assert!(matches!(written, FolderWrite::Applied(_)));
        identity
    }

    fn read(&self, identity: &FolderIdentity) -> FolderRead {
        self.index.read_folder_observation(identity).unwrap()
    }

    fn residence(&self, chat: usize) -> Option<Residence> {
        let addr = SessionAddr(broca_core::session_addr(&self.sessions[chat]));
        let backend = LocalBackend::new(StorageClass::Durable.store_root(&self.root));
        backend
            .read_stored_head(&addr)
            .unwrap()
            .map(|(bytes, _)| head::open(&bytes, &deployment()).unwrap().0.residence)
    }

    fn intent(&self) -> Option<String> {
        let path = CutStore::new(&self.root).path(CUT);
        let state: CutState = move_fence::read_json(&path).unwrap().unwrap();
        state.intent.map(|intent| intent.op)
    }

    fn fence(&self) -> PathBuf {
        self.artifacts
            .move_sidecar(&session_plan(&self.sessions[0]))
    }
}

async fn exported(root: &Path, names: &[&str]) -> (Rig, Arc<Streams>) {
    exported_with_cipher(root, names, Cipher::XChaCha20Poly1305).await
}

async fn exported_with_cipher(root: &Path, names: &[&str], cipher: Cipher) -> (Rig, Arc<Streams>) {
    let backend = LocalBackend::new(StorageClass::Durable.store_root(root));
    let mut streams = Vec::new();
    for name in names {
        let bind = session(name);
        let addr = SessionAddr(broca_core::session_addr(&bind));
        let key = deployment().creating(cipher);
        Session::create(&backend, addr.clone(), triple(&bind), &key, false)
            .await
            .unwrap()
            .close()
            .await
            .unwrap();
        let (bytes, version) = backend.read_stored_head(&addr).unwrap().unwrap();
        assert_eq!(head::open(&bytes, &key).unwrap().0.cipher(), cipher);
        let export =
            moves::Export::pinned(&backend, &addr, version, StorageClass::Durable.name(), &key)
                .await
                .unwrap();
        streams.push((bind, moves::append_stream(&[], &export)));
    }
    let streams = Arc::new(Streams {
        exports: streams,
        before_activate: Mutex::default(),
    });
    let rig = Rig::new(root.to_path_buf(), streams.clone()).await;
    rig.call("prepare").await.unwrap();
    rig.call("export").await.unwrap();
    (rig, streams)
}

fn assert_retired_after_head_failure(rig: &Rig, identity: &FolderIdentity, before: &FolderRecord) {
    let FolderRead::Present(retired) = rig.read(identity) else {
        panic!("a failed head change must leave retired evidence");
    };
    assert_ne!(retired.revision, before.revision);
    assert_eq!(retired.value.minimum_epoch, 17);
    assert_eq!(retired.value.history, FolderHistory::Had);
    assert!(retired.value.stamp.is_none());
}

#[tokio::test]
async fn folder_retirement_failed_release_head_write_keeps_the_retired_row() {
    for cipher in [Cipher::None, Cipher::XChaCha20Poly1305] {
        let (source, _) =
            exported_with_cipher(&test_root("failed-release"), &["chat"], cipher).await;
        let identity = source.plant(0);
        let FolderRead::Present(before) = source.read(&identity) else {
            panic!("expected a usable observation before release");
        };
        let addr = SessionAddr(broca_core::session_addr(&identity.bind));
        let root = StorageClass::Durable.store_root(&source.root);
        let backend = LocalBackend::new(&root);
        let frozen = backend.read_stored_head(&addr).unwrap().unwrap();
        assert!(matches!(source.residence(0), Some(Residence::Moving(_))));
        // The current head and the pinned export stay readable. The release writes its next
        // version, but cannot open the temporary file that would replace the current head.
        let blocker = root.join("heads").join(&addr.0).join("head.tmp");
        std::fs::create_dir(&blocker).unwrap();

        let refused = source.call("release").await.unwrap_err();
        assert_eq!(refused.code.as_str(), "unavailable");
        assert!(refused.message.starts_with("Backend(Io("), "{refused:?}");
        let attempted = backend
            .read_head_version(&addr, frozen.1 + 1)
            .unwrap()
            .unwrap();
        assert!(matches!(
            head::open(&attempted, &deployment()).unwrap().0.residence,
            Residence::Moved(_)
        ));
        assert_eq!(backend.read_stored_head(&addr).unwrap(), Some(frozen));
        assert!(source.fence().with_extension("moving").is_file());
        assert!(!source.fence().with_extension("moved").exists());
        assert_eq!(source.intent().as_deref(), Some("release"));
        assert_retired_after_head_failure(&source, &identity, &before);

        std::fs::remove_dir(&blocker).unwrap();
        source.call("release").await.unwrap();
        assert!(matches!(source.residence(0), Some(Residence::Moved(_))));
        assert!(source.fence().with_extension("moved").is_file());
        assert!(source.intent().is_none());
        assert_eq!(source.read(&identity), FolderRead::Absent);
    }
}

#[tokio::test]
#[cfg(feature = "test-clock")]
async fn a_move_back_clears_only_the_incoming_history_mark_even_after_the_head_rename() {
    use broca_session_store::codec::Id128;
    for cipher in [Cipher::None, Cipher::XChaCha20Poly1305] {
        for interrupted in [false, true] {
            let root = test_root("return-tombstones");
            let bind = session("returning-chat");
            let addr = SessionAddr(broca_core::session_addr(&bind));
            let source = root.join("source");
            let key = deployment().creating(cipher);
            let backend =
                LocalBackend::for_state_root(StorageClass::Durable.store_root(&source), &source);
            let history = Id128([33; 16]);
            let writer = Session::create_after_replacement(
                &backend,
                addr.clone(),
                triple(&bind),
                &key,
                1,
                history,
            )
            .await
            .unwrap();
            let incarnation = broca_session_store::codec::hex(&writer.head().incarnation.0);
            writer.close().await.unwrap();
            let (_, version) = backend.read_stored_head(&addr).unwrap().unwrap();
            let export =
                moves::Export::pinned(&backend, &addr, version, StorageClass::Durable.name(), &key)
                    .await
                    .unwrap();
            let streams = Arc::new(Streams {
                exports: vec![(bind.clone(), moves::append_stream(&[], &export))],
                before_activate: Mutex::default(),
            });
            for matched in [false, true] {
                let receiver =
                    Rig::new(root.join(format!("receiver-{matched}")), streams.clone()).await;
                let incoming = broca_session_store::codec::hex(&history.0);
                let older = "11".repeat(16);
                let moved = |id| move_fence::moved_path(&receiver.root, &addr.0, id);
                let sidecar = move_fence::moving_path(&receiver.root, &addr.0);
                for id in [None, Some(older.as_str())]
                    .into_iter()
                    .chain(matched.then_some(Some(incoming.as_str())))
                {
                    let scope = id.map(|identity| move_fence::MovedHistory {
                        incarnation: &incarnation,
                        identity,
                    });
                    let wanted = move_fence::Freeze {
                        cut_id: "old-cut".into(),
                        end_offset: 1,
                        lineage_id: "old-lineage".into(),
                        store_head_version: None,
                    };
                    move_fence::freeze_history(&receiver.root, &sidecar, &wanted, scope)
                        .unwrap()
                        .unwrap();
                    move_fence::release_history(
                        &receiver.root,
                        &sidecar,
                        "old-cut",
                        "elsewhere",
                        scope,
                    )
                    .unwrap()
                    .unwrap();
                }
                receiver.call("import").await.unwrap();
                if interrupted {
                    moves::stops::fail_next_head_sync(&receiver.root);
                    assert!(receiver.call("activate").await.is_err());
                    assert!(matches!(receiver.residence(0), Some(Residence::Local(()))));
                    assert_eq!(moved(Some(&incoming)).is_file(), matched);
                }
                receiver.call("activate").await.unwrap();
                assert!(matches!(receiver.residence(0), Some(Residence::Local(()))));
                assert!(moved(None).is_file());
                assert!(moved(Some(&older)).is_file());
                assert!(!moved(Some(&incoming)).exists());
                let store = receiver.artifacts.store_runtime().unwrap();
                assert!(store.check_move(&bind, false).is_ok());
            }
        }
    }
}

#[tokio::test]
async fn folder_retirement_failed_activation_head_rename_keeps_the_retired_row() {
    for cipher in [Cipher::None, Cipher::XChaCha20Poly1305] {
        let root = test_root("failed-activation");
        let (_, streams) = exported_with_cipher(&root.join("source"), &["chat"], cipher).await;
        let receiver = Rig::new(root.join("receiver"), streams.clone()).await;
        receiver.call("import").await.unwrap();
        let identity = receiver.plant(0);
        let FolderRead::Present(before) = receiver.read(&identity) else {
            panic!("expected a usable observation before activation");
        };
        let addr = SessionAddr(broca_core::session_addr(&identity.bind));
        let relative_head = Path::new("heads").join(&addr.0).join("head");
        let blocker = StorageClass::Durable
            .store_root(&receiver.root)
            .join(&relative_head);
        let staged = receiver
            .artifacts
            .store_staged(CUT, &session_plan(&identity.bind));
        let staged_head = std::fs::read(staged.join(&relative_head)).unwrap();
        // Install the blocker after validation so it is the real publication rename, not
        // the staging check, that fails. The staged head stays available for replay.
        *streams.before_activate.lock().unwrap() = Some(Box::new({
            let blocker = blocker.clone();
            move || broca_owner_only::create_dir_all(&blocker).unwrap()
        }));

        let refused = receiver.call("activate").await.unwrap_err();
        assert_eq!(refused.code.as_str(), "unavailable");
        assert!(refused.message.starts_with("Backend(Io("), "{refused:?}");
        assert!(blocker.is_dir());
        assert_eq!(
            std::fs::read(staged.join(&relative_head)).unwrap(),
            staged_head
        );
        assert_eq!(receiver.intent().as_deref(), Some("activate"));
        assert_retired_after_head_failure(&receiver, &identity, &before);

        std::fs::remove_dir(&blocker).unwrap();
        assert!(receiver.residence(0).is_none());
        receiver.call("activate").await.unwrap();
        assert!(matches!(receiver.residence(0), Some(Residence::Local(()))));
        assert!(receiver.intent().is_none());
        assert_eq!(receiver.read(&identity), FolderRead::Absent);
    }
}

#[tokio::test]
async fn folder_retirement_lasting_refusal_uses_the_operations_allowed_code() {
    for cipher in [Cipher::None, Cipher::XChaCha20Poly1305] {
        let root = test_root("lasting-refusal");
        let (source, streams) = exported_with_cipher(&root.join("source"), &["chat"], cipher).await;
        let receiver = Rig::new(root.join("receiver"), streams).await;
        receiver.call("import").await.unwrap();
        for rig in [&source, &receiver] {
            let identity = rig.plant(0);
            let writer = rusqlite::Connection::open(rig.root.join("run-index.db")).unwrap();
            assert_eq!(
                writer
                    .execute(
                        "UPDATE session_folder_observations SET stamp_epoch = x'ff'",
                        []
                    )
                    .unwrap(),
                1
            );
            assert_eq!(rig.read(&identity), FolderRead::Unreadable);
        }

        let activated = receiver.call("activate").await.unwrap_err();
        assert_eq!(activated.code.as_str(), "participant_failed");
        let detail = activated.participant_failed_detail().unwrap().unwrap();
        assert_eq!(
            detail.reason.as_deref(),
            Some("folder_observation_retirement_refused")
        );
        assert_eq!(
            activated.message,
            "Folder observation does not permit retirement."
        );
        assert!(receiver.residence(0).is_none());

        let released = source.call("release").await.unwrap_err();
        assert_eq!(released.code.as_str(), "unavailable");
        assert_eq!(
            serde_json::to_value(&released).unwrap()["detail"],
            Value::Null
        );
        assert_eq!(released.message, activated.message);
        assert!(matches!(source.residence(0), Some(Residence::Moving(_))));
    }
}

#[tokio::test]
async fn folder_retirement_removes_different_physical_permission_before_publishing() {
    let root = test_root("before-publication");
    let (_, streams) = exported(&root.join("source"), &["chat"]).await;
    let receiver = Rig::new(root.join("receiver"), streams.clone()).await;
    receiver.call("import").await.unwrap();
    let identity = receiver.plant(0);
    let incoming_addr = SessionAddr(broca_core::session_addr(&identity.bind));
    let export = moves::Export::decode(
        moves::last_export(&streams.exports[0].1).unwrap(),
        &incoming_addr,
        &deployment(),
    )
    .unwrap();
    let (incoming, _) = export.head(&incoming_addr, &deployment()).unwrap();
    assert_ne!(incoming.session_id.0, identity.session_id);
    assert_ne!(incoming.incarnation.0, identity.incarnation);
    assert_ne!(export.header.class, identity.class.name());
    assert!(receiver.residence(0).is_none());
    *streams.before_activate.lock().unwrap() = Some(Box::new({
        let index = receiver.index.clone();
        let store = StorageClass::Durable.store_root(&receiver.root);
        let identity = identity.clone();
        move || {
            assert!(LocalBackend::new(store)
                .read_stored_head(&incoming_addr)
                .unwrap()
                .is_none());
            let FolderRead::Present(row) = index.read_folder_observation(&identity).unwrap() else {
                panic!("expected a retired row before publication")
            };
            assert_eq!(row.value.minimum_epoch, 17);
            assert!(row.value.stamp.is_none());
        }
    }));
    receiver.call("activate").await.unwrap();
    assert!(streams.before_activate.lock().unwrap().is_none());
    assert!(matches!(receiver.residence(0), Some(Residence::Local(()))));
    assert_eq!(receiver.read(&identity), FolderRead::Absent);
}

#[tokio::test]
async fn folder_retirement_source_part_apply_never_contends_with_a_ticket() {
    use broca_records::move_fence::hold::{self, Hold, Midstate};

    let (rig, _) = exported(&test_root("part-hold"), &["part"]).await;
    let bind = &rig.sessions[0];
    let addr = broca_core::session_addr(bind);
    let identity = rig.plant(0);
    let before = rig.read(&identity);
    let ticket = hold_test_ticket(
        &rig.root.join("run-index.db"),
        rig.index.clone(),
        identity.clone(),
    )
    .await;
    let hold = Hold {
        cut_id: CUT.into(),
        from_offset: 0,
        midstate: Midstate {
            chaining: String::new(),
            tail: String::new(),
        },
        end_offset: 1,
        digest: "synthetic-digest".into(),
    };
    hold::take_hold(&rig.root, &addr, &hold).unwrap().unwrap();
    let request = Request::decode(
        "agent_data.release",
        &json!({"cutId": CUT, "refs": [part_ref(bind)], "holder": "receiver"}),
    )
    .unwrap();
    let key = broca_core::lease_key_for(bind);
    let _lease = rig.artifacts.leases.acquire(&key).unwrap();
    // Source parts end their hold without releasing the head. FileCutArtifacts::apply
    // reaches this same branch with the cut's session exclusion in service.
    let head_before = rig.residence(0);
    rig.artifacts
        .store_apply(CUT, &part_plan(bind), Op::Release, &request)
        .await
        .unwrap();
    assert!(hold::read_hold(&rig.root, &addr).unwrap().is_none());
    assert_eq!(rig.residence(0), head_before);
    assert_eq!(rig.read(&identity), before);
    drop(ticket);
}

#[tokio::test]
async fn folder_retirement_held_ticket_blocks_only_the_second_chat_and_the_live_cut_replays() {
    for op in ["release", "activate"] {
        let root = test_root(op);
        let (source, streams) = exported(&root.join("source"), &["first", "second"]).await;
        let rig = if op == "release" {
            source
        } else {
            let receiver = Rig::new(root.join("receiver"), streams).await;
            receiver.call("import").await.unwrap();
            receiver
        };
        let first = rig.plant(0);
        let second = rig.plant(1);
        let before = rig.read(&second);
        let first_head = rig.residence(0);
        let second_head = rig.residence(1);
        let ticket = hold_test_ticket(
            &rig.root.join("run-index.db"),
            rig.index.clone(),
            second.clone(),
        )
        .await;

        let refusal = rig.call(op).await.unwrap_err();
        assert_eq!(refusal.code.as_str(), "unavailable");
        assert_eq!(refusal.message, "Folder observation is in use.");
        assert_eq!(
            serde_json::to_value(&refusal).unwrap()["detail"],
            Value::Null
        );
        assert_eq!(rig.intent().as_deref(), Some(op));
        assert_ne!(rig.residence(0), first_head);
        assert_eq!(rig.residence(1), second_head);
        assert_eq!(rig.read(&first), FolderRead::Absent);
        assert_eq!(rig.read(&second), before);
        assert_eq!(
            rig.call("abort").await.unwrap_err().message,
            "another cut operation is pending"
        );
        assert_eq!(rig.intent().as_deref(), Some(op));

        drop(ticket);
        rig.call(op).await.unwrap();
        assert!(rig.intent().is_none());
        assert_ne!(rig.residence(1), second_head);
        assert_eq!(rig.read(&second), FolderRead::Absent);
    }
}

fn test_root(label: &str) -> PathBuf {
    use std::sync::atomic::{AtomicU64, Ordering};
    static NEXT: AtomicU64 = AtomicU64::new(0);
    broca_test_support::scratch_root().join(format!(
        "move-folder-{}-{label}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ))
}

async fn abort_during_release_write(phase: Write) {
    use std::sync::mpsc;

    let (rig, _) = exported(&test_root("abort"), &["chat"]).await;
    let rig = Arc::new(rig);
    let identity = rig.plant(0);
    let (reached, arrived) = mpsc::channel();
    let (resume, waiter) = mpsc::channel();
    let protected = tokio::spawn({
        let rig = rig.clone();
        async move {
            before_next_write(phase, move || {
                reached.send(()).unwrap();
                waiter.recv_timeout(EVENT_HANG_GUARD).unwrap();
            });
            rig.call("release").await
        }
    });
    let abort = protected.abort_handle();
    let contender = std::thread::spawn({
        let rig = rig.clone();
        move || {
            arrived.recv_timeout(EVENT_HANG_GUARD).unwrap();
            abort.abort();
            assert!(rig.artifacts.plans.lock().unwrap().contains_key(CUT));
            let key = broca_core::lease_key_for(&rig.sessions[0]);
            assert!(matches!(
                rig.artifacts.leases.acquire(&key),
                Err(broca_core::LeaseError::Held { .. })
            ));
            assert_eq!(
                matches!(rig.residence(0), Some(Residence::Moved(_))),
                phase == Write::Invalidate
            );
            resume.send(()).unwrap();
        }
    });
    let outcome = broca_test_support::wait_for("release after abort", protected, || {
        "release did not leave the blocking section".into()
    })
    .await;
    contender.join().unwrap();
    // Both SQLite calls and the release head/fence writes run in one poll once it enters
    // retirement. Aborting that poll cannot interrupt the normal completion.
    outcome.unwrap().unwrap();
    assert!(matches!(rig.residence(0), Some(Residence::Moved(_))));
    assert!(rig.intent().is_none());
    assert!(rig.artifacts.plans.lock().unwrap().is_empty());
    assert!(!rig.fence().with_extension("moving").exists());
    assert!(rig.fence().with_extension("moved").exists());
    let key = broca_core::lease_key_for(&rig.sessions[0]);
    let _next_lease = rig.artifacts.leases.acquire(&key).unwrap();
    assert_eq!(rig.read(&identity), FolderRead::Absent);
    let ticket = hold_test_ticket(
        &rig.root.join("run-index.db"),
        rig.index.clone(),
        rig.plant(0),
    )
    .await;
    assert!(matches!(rig.read(&identity), FolderRead::Present(_)));
    drop(ticket);
}

#[tokio::test]
async fn folder_retirement_abort_keeps_cut_exclusion_on_current_thread() {
    for phase in [Write::Retire, Write::Invalidate] {
        abort_during_release_write(phase).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn folder_retirement_abort_keeps_cut_exclusion_on_serving_runtime() {
    for phase in [Write::Retire, Write::Invalidate] {
        abort_during_release_write(phase).await;
    }
}

#[tokio::test]
async fn folder_retirement_release_cleanup_panic_or_fence_error_keeps_the_original_result() {
    for panic in [false, true] {
        let (rig, _) = exported(&test_root("release-cleanup"), &["chat"]).await;
        let identity = rig.plant(0);
        let fence = rig.fence().with_extension("moved");
        before_next_write(Write::Invalidate, {
            let fence = fence.clone();
            move || {
                if panic {
                    panic!("synthetic invalidation panic");
                }
                // A directory in place of the tombstone makes the existing fence write fail.
                std::fs::create_dir(fence).unwrap();
            }
        });
        let released = rig.call("release").await;
        assert!(matches!(rig.residence(0), Some(Residence::Moved(_))));
        if panic {
            released.unwrap();
            assert!(rig.intent().is_none());
            assert!(fence.is_file());
            assert!(!rig.fence().with_extension("moving").exists());
            let FolderRead::Present(row) = rig.read(&identity) else {
                panic!("retired row was lost")
            };
            assert_eq!(row.value.minimum_epoch, 17);
            assert!(row.value.stamp.is_none());
        } else {
            let error = released.unwrap_err();
            assert_eq!(error.code.as_str(), "unavailable");
            assert_ne!(
                error.message,
                "Folder observation retirement could not be stored."
            );
            assert_eq!(rig.intent().as_deref(), Some("release"));
            assert_eq!(rig.read(&identity), FolderRead::Absent);
            std::fs::remove_dir(&fence).unwrap();
            rig.call("release").await.unwrap();
            assert!(fence.is_file());
            assert!(rig.intent().is_none());
        }
    }
}

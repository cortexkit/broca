use super::*;
use crate::registry::OpenError;
use crate::retention::store::OperatorDeletion;
use crate::store_head::{
    folder_claim::retirement::{test_hooks::before_next_write, Write},
    folder_observation::hold_test_ticket,
};
use crate::store_open::StoreRuntimeSetup;
use broca_protocol::{BindPrincipal, SessionScope};
use broca_records::move_fence;
use broca_session_store::{codec::hex, session::moves};
use broca_store::{
    session_folder::{
        FolderHistory, FolderIdentity, FolderRead, FolderRecord, FolderStamp, FolderUpdate,
        FolderWrite,
    },
    SqliteStore,
};

fn open_index(root: &std::path::Path) -> Arc<SqliteStore> {
    let path = root.join("run-index.db");
    let index = Arc::new(SqliteStore::open(&path).unwrap());
    assert!(!index.check_copy(&path).unwrap());
    index
}

async fn indexed(name: &str, executor: Arc<dyn RunExecutor>) -> (Rig, Arc<SqliteStore>) {
    let root = broca_test_support::scratch_root().join(format!(
        "retention-store-folder-{name}-{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).unwrap();
    let index = open_index(&root);
    let runtime = StoreRuntimeSetup {
        outgoing_receipts: None,
        state_root: root.clone(),
        run_index: Some(index.clone()),
        executor: executor.clone(),
        idle_ttl: Duration::from_secs(600),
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
    (
        Rig::with_opened_runtime(root, executor, runtime).await,
        index,
    )
}

fn plant(rig: &Rig, index: &SqliteStore, key: &BindIdentity) -> FolderIdentity {
    let head = rig.runtime.stored_head_at(&addr(key)).unwrap().unwrap();
    let identity = FolderIdentity {
        bind: key.clone(),
        class: rig.runtime.class_of(key).unwrap().unwrap(),
        session_id: head.session_id.0,
        incarnation: head.incarnation.0,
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
    };
    write_stamp(index, &identity);
    identity
}

fn write_stamp(index: &SqliteStore, identity: &FolderIdentity) {
    assert!(matches!(
        index
            .compare_replace_folder_observation(
                identity,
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
            .unwrap(),
        FolderWrite::Applied(_)
    ));
}

fn read(index: &SqliteStore, identity: &FolderIdentity) -> FolderRead {
    index.read_folder_observation(identity).unwrap()
}

fn row(index: &SqliteStore, identity: &FolderIdentity) -> FolderRecord {
    let FolderRead::Present(row) = read(index, identity) else {
        panic!("expected a folder observation");
    };
    row
}

fn assert_retired(index: &SqliteStore, identity: &FolderIdentity, before: &FolderRecord) {
    let retired = row(index, identity);
    assert_ne!(retired.revision, before.revision);
    assert_eq!(retired.value.minimum_epoch, 17);
    assert_eq!(retired.value.history, FolderHistory::Had);
    assert!(retired.value.stamp.is_none());
}

async fn move_away(rig: &Rig, key: &BindIdentity) {
    let backend = rig.runtime.backend(StorageClass::Durable);
    let addr = addr(key);
    let version = backend.read_stored_head(&addr).unwrap().unwrap().1;
    let deployment = rig.runtime.deployment();
    moves::freeze(&backend, &addr, version, "cut", deployment)
        .await
        .unwrap();
    moves::release(&backend, &addr, "cut", "holder", Some("box"), deployment)
        .await
        .unwrap();
    // No sidecar: a restored moved head has to publish its fence before deleting the copy.
}

#[derive(Clone, Copy, Debug)]
enum Entry {
    Expiry,
    Operator,
    Left,
    Moved,
}

const ENTRIES: [Entry; 4] = [Entry::Expiry, Entry::Operator, Entry::Left, Entry::Moved];

impl Entry {
    fn class(self) -> StorageClass {
        match self {
            Self::Expiry => StorageClass::Ephemeral,
            Self::Operator | Self::Left | Self::Moved => StorageClass::Durable,
        }
    }

    async fn seed(self, rig: &Rig, key: &BindIdentity) {
        let retention = matches!(self, Self::Expiry).then_some(SECONDS);
        rig.seed_in(
            self.class(),
            key,
            &[
                store_start("r1", retention, STARTED_MS),
                store_end("r1", ENDED_MS),
                store_billed("r1"),
            ],
            false,
        )
        .await;
        match self {
            Self::Left => leaving::mark_as_left(rig, key, false),
            Self::Moved => move_away(rig, key).await,
            _ => {}
        }
    }

    async fn delete(self, rig: &Rig, key: &BindIdentity) -> Result<(), String> {
        let result = match self {
            Self::Expiry => {
                rig.service
                    .expire_store_session(
                        &rig.runtime,
                        &rig.runtime.backend(self.class()),
                        self.class(),
                        &addr(key),
                        DEADLINE_MS,
                        None,
                    )
                    .await?
                    .as_ref()
                    == Some(key)
            }
            Self::Operator => {
                rig.service
                    .delete_store_session_for_operator(&rig.runtime, key, DEADLINE_MS, false)
                    .await?
                    == OperatorDeletion::Deleted
            }
            Self::Left | Self::Moved => {
                let head = rig.runtime.stored_head_at(&addr(key))?.unwrap();
                let incarnation = hex(&head.incarnation.0);
                if matches!(self, Self::Left) {
                    return rig
                        .service
                        .delete_left_session(&rig.runtime, key, &incarnation, DEADLINE_MS)
                        .await;
                }
                return match rig
                    .service
                    .delete_moved_session(&rig.runtime, key, &incarnation, DEADLINE_MS)
                    .await
                {
                    Ok(()) => Ok(()),
                    Err(OpenError::Open(message)) => Err(message),
                    Err(other) => panic!("moved-source deletion met another move: {other:?}"),
                };
            }
        };
        assert!(result, "{self:?} did not delete the fixture");
        Ok(())
    }
}

fn other_connection(rig: &Rig) -> rusqlite::Connection {
    broca_store::open_sqlite_writer(
        &rig.root.join("run-index.db"),
        rusqlite::OpenFlags::SQLITE_OPEN_READ_WRITE,
    )
    .unwrap()
}

#[tokio::test]
async fn folder_retention_success_forgets_each_deleted_chat_but_preserves_its_neighbor() {
    let (mut rig, index) = indexed("success", Arc::new(NoRuns)).await;
    let neighbor = rig.key("neighbor");
    Entry::Operator.seed(&rig, &neighbor).await;
    let neighbor_identity = plant(&rig, &index, &neighbor);
    let neighbor_before = read(&index, &neighbor_identity);
    let mut deleted = Vec::new();
    for entry in ENTRIES {
        let key = rig.key(&format!("{entry:?}"));
        entry.seed(&rig, &key).await;
        let identity = plant(&rig, &index, &key);
        entry.delete(&rig, &key).await.unwrap();
        assert!(rig.runtime.stored_head_at(&addr(&key)).unwrap().is_none());
        assert_eq!(read(&index, &identity), FolderRead::Absent);
        assert_eq!(read(&index, &neighbor_identity), neighbor_before);
        deleted.push(identity);
    }
    let root = rig.root.clone();
    rig.borrowed_root = true;
    drop(rig);
    drop(index);

    let reopened = open_index(&root);
    assert_eq!(read(&reopened, &neighbor_identity), neighbor_before);
    for identity in deleted {
        assert_eq!(read(&reopened, &identity), FolderRead::Absent);
    }
    drop(reopened);
    broca_test_support::remove_rig_dir(&root);
}

#[tokio::test]
async fn folder_retention_preflight_errors_are_fixed_and_leave_every_head_unchanged() {
    let (rig, index) = indexed("refusals", Arc::new(NoRuns)).await;
    let sql = other_connection(&rig);
    for entry in ENTRIES {
        let key = rig.key(&format!("{entry:?}"));
        entry.seed(&rig, &key).await;
        let identity = plant(&rig, &index, &key);
        let backend = rig.runtime.backend(entry.class());
        let address = addr(&key);
        let before = backend.read_stored_head(&address).unwrap().unwrap();
        let usable = row(&index, &identity);

        let ticket = hold_test_ticket(
            &rig.root.join("run-index.db"),
            index.clone(),
            identity.clone(),
        )
        .await;
        assert_eq!(
            entry.delete(&rig, &key).await,
            Err("Folder observation is in use.".into())
        );
        drop(ticket);
        assert_eq!(row(&index, &identity), usable);
        assert_eq!(
            backend.read_stored_head(&address).unwrap(),
            Some(before.clone())
        );

        sql.execute(
            "UPDATE session_folder_observations SET stamp_epoch = X'00' WHERE address = ?1",
            [&address.0],
        )
        .unwrap();
        assert_eq!(
            entry.delete(&rig, &key).await,
            Err("Folder observation does not permit retirement.".into())
        );
        assert_eq!(
            backend.read_stored_head(&address).unwrap(),
            Some(before.clone())
        );
        sql.execute(
            "UPDATE session_folder_observations SET stamp_epoch = ?1 WHERE address = ?2",
            rusqlite::params![17_u64.to_be_bytes().as_slice(), address.0],
        )
        .unwrap();
        assert_eq!(row(&index, &identity), usable);

        before_next_write(Write::Retire, || panic!("synthetic retirement panic"));
        assert_eq!(
            entry.delete(&rig, &key).await,
            Err("Folder observation retirement could not be stored.".into())
        );
        assert_eq!(row(&index, &identity), usable);
        assert_eq!(backend.read_stored_head(&address).unwrap(), Some(before));
        entry.delete(&rig, &key).await.unwrap();
        assert_eq!(read(&index, &identity), FolderRead::Absent);
    }
}

#[tokio::test]
async fn folder_retention_requires_an_available_index_even_without_an_observation_table() {
    let (rig, _index) = indexed("no-table", Arc::new(NoRuns)).await;
    let key = rig.key("chat");
    Entry::Operator.seed(&rig, &key).await;
    let backend = rig.runtime.backend(StorageClass::Durable);
    let address = addr(&key);
    let before = backend.read_stored_head(&address).unwrap().unwrap();
    let sql = other_connection(&rig);
    let tables: u32 = sql
        .query_row(
            "SELECT count(*) FROM sqlite_schema WHERE name = 'session_folder_observations'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(tables, 0);
    sql.execute_batch("BEGIN IMMEDIATE").unwrap();
    assert_eq!(
        Entry::Operator.delete(&rig, &key).await,
        Err("Folder observation retirement could not be stored.".into())
    );
    assert_eq!(backend.read_stored_head(&address).unwrap(), Some(before));
    sql.execute_batch("ROLLBACK").unwrap();
    Entry::Operator.delete(&rig, &key).await.unwrap();
}

#[tokio::test]
async fn folder_retention_bad_counter_keeps_moved_head_fence_and_held_call() {
    let (rig, index) = indexed("counter", Arc::new(NoRuns)).await;
    let key = rig.key("chat");
    let mut records = finished_with_held_calls(None).to_vec();
    let [Record::Input(mut input), _] = leaving::user_message(1, 1) else {
        panic!("expected a run input");
    };
    input.tags_v1 = Some(serde_json::json!("not ledger tags"));
    records.insert(1, Record::Input(input));
    rig.seed_in(StorageClass::Durable, &key, &records, false)
        .await;
    move_away(&rig, &key).await;
    let seen = Arc::new(SeenWithdrawals {
        runtime: rig.runtime.clone(),
        key: key.clone(),
        seen: Default::default(),
    });
    rig.service.set_withdraw_before_delete(seen.clone());
    let identity = plant(&rig, &index, &key);
    let before = row(&index, &identity);
    let address = addr(&key);
    let backend = rig.runtime.backend(StorageClass::Durable);
    let head = backend.read_stored_head(&address).unwrap().unwrap();
    let cipher = rig
        .runtime
        .stored_head_at(&address)
        .unwrap()
        .unwrap()
        .cipher();
    let calls = super::super::held::held_at_deletion(
        &rig.runtime,
        StorageClass::Durable,
        cipher,
        &seqs(records),
    );
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].call_key, "lineage:open");
    let fence = rig.runtime.moved_file(&key).with_extension("moved");
    assert!(!fence.exists());

    let error = Entry::Moved.delete(&rig, &key).await.unwrap_err();
    assert!(
        error.starts_with("the expired session's ledger tags:"),
        "{error}"
    );
    assert_eq!(row(&index, &identity), before);
    assert!(seen.seen.lock().unwrap().is_empty());
    assert_eq!(backend.read_stored_head(&address).unwrap(), Some(head));
    assert!(
        !fence.exists(),
        "a refused deletion must not publish the missing move fence"
    );
    assert!(expiry_markers(&rig, &key).is_empty());
}

fn expiry_markers(rig: &Rig, key: &BindIdentity) -> Vec<broca_session_store::expired::Marker> {
    broca_session_store::expired::read(
        &rig.ephemeral(),
        &addr(key),
        &triple(key),
        rig.runtime.deployment(),
    )
    .unwrap()
}

#[tokio::test]
async fn folder_retention_failed_move_fence_keeps_the_retired_floor() {
    let (rig, index) = indexed("fence-error", Arc::new(NoRuns)).await;
    let key = rig.key("chat");
    Entry::Moved.seed(&rig, &key).await;
    let identity = plant(&rig, &index, &key);
    let before = row(&index, &identity);
    let backend = rig.runtime.backend(StorageClass::Durable);
    let head = backend.read_stored_head(&addr(&key)).unwrap().unwrap();
    let fence = rig.runtime.moved_file(&key).with_extension("moved");
    let failed = move_fence::io_trace::install({
        let fence = fence.clone();
        move |event| {
            if event == move_fence::io_trace::Event::BeforePublish(fence.clone()) {
                return Err(std::io::Error::other("synthetic move fence write failure"));
            }
            Ok(())
        }
    });
    assert_eq!(
        Entry::Moved.delete(&rig, &key).await,
        Err("synthetic move fence write failure".into())
    );
    drop(failed);
    assert!(!fence.exists());
    assert!(expiry_markers(&rig, &key).is_empty());
    assert_eq!(backend.read_stored_head(&addr(&key)).unwrap(), Some(head));
    let reopened = open_index(&rig.root);
    assert_retired(&reopened, &identity, &before);

    Entry::Moved.delete(&rig, &key).await.unwrap();
    assert!(fence.is_file());
    assert_eq!(read(&reopened, &identity), FolderRead::Absent);
}

#[tokio::test]
async fn folder_retention_delete_error_after_head_rename_does_not_invalidate() {
    let (rig, index) = indexed("file-error", Arc::new(NoRuns)).await;
    let key = rig.key("chat");
    Entry::Moved.seed(&rig, &key).await;
    let identity = plant(&rig, &index, &key);
    let before = row(&index, &identity);
    let address = addr(&key);
    let store = StorageClass::Durable.store_root(&rig.root);
    // The mutator renames the head before removing the objects folder. A file in its place
    // fails that removal without making the head or log unreadable before deletion.
    let objects = store.join("objects").join(&address.0);
    std::fs::create_dir_all(objects.parent().unwrap()).unwrap();
    if objects.is_dir() {
        std::fs::remove_dir(&objects).unwrap();
    }
    std::fs::write(&objects, b"not a directory").unwrap();
    let error = Entry::Moved.delete(&rig, &key).await.unwrap_err();
    assert!(error.starts_with("Backend(Io("), "{error}");
    let backend = rig.runtime.backend(StorageClass::Durable);
    assert!(backend.read_stored_head(&address).unwrap().is_none());
    assert!(backend.deleted_head(&address).unwrap().is_some());
    assert!(rig
        .runtime
        .moved_file(&key)
        .with_extension("moved")
        .is_file());
    let reopened = open_index(&rig.root);
    assert_retired(&reopened, &identity, &before);

    std::fs::remove_file(objects).unwrap();
    let ticket = hold_test_ticket(&rig.root.join("run-index.db"), index, identity.clone()).await;
    rig.service
        .finish_moved_deletion(&rig.runtime, &key)
        .unwrap();
    assert!(backend.deleted_head(&address).unwrap().is_none());
    assert_retired(&reopened, &identity, &before);
    drop(ticket);
}

#[derive(Default)]
struct TransportEvictions(std::sync::Mutex<Vec<BindIdentity>>);

#[async_trait::async_trait]
impl RunExecutor for TransportEvictions {
    fn retire_session_transport(&self, key: &BindIdentity) {
        self.0.lock().unwrap().push(key.clone());
    }
}

#[tokio::test]
async fn folder_retention_invalidation_error_or_panic_does_not_replace_success() {
    for panic in [false, true] {
        let evictions = Arc::new(TransportEvictions::default());
        let (rig, index) = indexed(&format!("cleanup-{panic}"), evictions.clone()).await;
        let key = rig.key("chat");
        let address = addr(&key);
        Entry::Operator.seed(&rig, &key).await;
        let identity = plant(&rig, &index, &key);
        let before = row(&index, &identity);
        let root = StorageClass::Durable.store_root(&rig.root);
        let candidate = root.join("recovery-candidates").join(&address.0);
        crate::store_open::recovery_index::insert(&root, &address).unwrap();
        let requests = Arc::new(SqliteStore::open_in_memory().unwrap());
        requests
            .begin_stop_all(&address.0, "stop", "turn", 1)
            .unwrap();
        rig.registry.stop_alls().set_replies(requests.clone());
        if panic {
            before_next_write(Write::Invalidate, || panic!("synthetic invalidation panic"));
        } else {
            other_connection(&rig)
                .execute_batch(
                    "CREATE TRIGGER reject_final_invalidation BEFORE DELETE ON
                    session_folder_observations BEGIN SELECT RAISE(ABORT, 'synthetic row contents'); END",
                )
                .unwrap();
        }

        let capture = broca_test_support::LogCapture::new();
        capture
            .scope_future(Entry::Operator.delete(&rig, &key))
            .await
            .unwrap();
        let events = capture.events();
        let warnings: Vec<_> = events
            .iter()
            .filter(|event| {
                event.target.ends_with("folder_claim::retirement")
                    && event.level == tracing::Level::WARN
            })
            .collect();
        assert_eq!(warnings.len(), 1);
        assert_eq!(
            warnings[0].message(),
            "Could not invalidate retired folder observation."
        );
        assert_eq!(warnings[0].fields.len(), 1);
        assert!(rig.runtime.stored_head_at(&address).unwrap().is_none());
        assert_eq!(expiry_markers(&rig, &key)[0].expired_at_ms, DEADLINE_MS);
        assert_eq!(*evictions.0.lock().unwrap(), [key]);
        assert!(!root.join("retained").join(&address.0).exists());
        assert!(!candidate.exists());
        assert_eq!(requests.stop_all_request(&address.0, "stop").unwrap(), None);
        assert_retired(&index, &identity, &before);
    }
}

#[tokio::test]
async fn folder_retention_invalidation_precedes_existing_operator_post_commit_error() {
    let (rig, index) = indexed("post-commit", Arc::new(NoRuns)).await;
    let key = rig.key("chat");
    Entry::Operator.seed(&rig, &key).await;
    let identity = plant(&rig, &index, &key);
    let candidate = StorageClass::Durable
        .store_root(&rig.root)
        .join("recovery-candidates")
        .join(addr(&key).0);
    // Operator recovery-candidate removal runs after the deletion and still returns its error.
    std::fs::create_dir_all(&candidate).unwrap();
    let expected_error = std::fs::remove_file(&candidate).unwrap_err().to_string();

    assert_eq!(
        Entry::Operator.delete(&rig, &key).await,
        Err(expected_error)
    );
    assert!(rig.runtime.stored_head_at(&addr(&key)).unwrap().is_none());
    assert_eq!(read(&index, &identity), FolderRead::Absent);
    std::fs::remove_dir(&candidate).unwrap();
    assert_eq!(
        rig.service
            .delete_store_session_for_operator(&rig.runtime, &key, DEADLINE_MS, false)
            .await,
        Ok(OperatorDeletion::Absent)
    );
}

async fn abort_during_deletion_write(label: &str, phase: Write) {
    use broca_test_support::EVENT_HANG_GUARD;
    use std::sync::mpsc;

    let evictions = Arc::new(TransportEvictions::default());
    let (rig, index) = indexed(label, evictions.clone()).await;
    let rig = Arc::new(rig);
    let key = rig.key("chat");
    Entry::Operator.seed(&rig, &key).await;
    let identity = plant(&rig, &index, &key);
    let (reached, arrived) = mpsc::channel();
    let (resume, waiter) = mpsc::channel();
    let deletion = tokio::spawn({
        let (rig, key) = (rig.clone(), key.clone());
        async move {
            before_next_write(phase, move || {
                reached.send(()).unwrap();
                waiter.recv_timeout(EVENT_HANG_GUARD).unwrap();
            });
            Entry::Operator.delete(&rig, &key).await
        }
    });
    let abort = deletion.abort_handle();
    let contender = std::thread::spawn({
        let (rig, key) = (rig.clone(), key.clone());
        move || {
            arrived.recv_timeout(EVENT_HANG_GUARD).unwrap();
            abort.abort();
            assert!(rig.service.store_deletion_in_flight(&key));
            assert!(rig.service.lease(&key).is_err());
            assert_eq!(
                rig.runtime.stored_head_at(&addr(&key)).unwrap().is_none(),
                phase == Write::Invalidate
            );
            resume.send(()).unwrap();
        }
    });
    let outcome = broca_test_support::wait_for("deletion after abort", deletion, || {
        "deletion did not leave the blocking section".into()
    })
    .await;
    contender.join().unwrap();
    // No held-call withdrawal or persisted stop requests suspend this fixture after retirement.
    outcome.unwrap().unwrap();
    assert!(!rig.service.store_deletion_in_flight(&key));
    let _next_lease = rig.service.lease(&key).unwrap();
    assert!(rig.runtime.stored_head_at(&addr(&key)).unwrap().is_none());
    assert_eq!(expiry_markers(&rig, &key)[0].expired_at_ms, DEADLINE_MS);
    assert_eq!(*evictions.0.lock().unwrap(), [key]);
    assert_eq!(read(&index, &identity), FolderRead::Absent);
    let ticket = hold_test_ticket(
        &rig.root.join("run-index.db"),
        index.clone(),
        identity.clone(),
    )
    .await;
    write_stamp(&index, &identity);
    assert!(row(&index, &identity).value.stamp.unwrap().usable);
    drop(ticket);
}

#[tokio::test]
async fn folder_retention_abort_keeps_the_lease_on_current_thread() {
    abort_during_deletion_write("abort-local-retire", Write::Retire).await;
    abort_during_deletion_write("abort-local-invalidate", Write::Invalidate).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn folder_retention_abort_keeps_the_lease_on_serving_runtime() {
    abort_during_deletion_write("abort-serving-retire", Write::Retire).await;
    abort_during_deletion_write("abort-serving-invalidate", Write::Invalidate).await;
}

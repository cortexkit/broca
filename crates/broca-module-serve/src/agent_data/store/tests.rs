use super::*;
use broca_module::{
    opener::DefaultOpener,
    store_open::{self, StoreRuntime, StoreSlot},
};
use broca_records::session_storage::StorageClass;
use broca_session_store::{keys::DeploymentKey, record::Record, setup::SetupStore};
use std::cell::RefCell;

thread_local! {
    static HEAD_TO_REMOVE: RefCell<Option<PathBuf>> = const { RefCell::new(None) };
}

pub(super) fn remove_head_after_read() {
    if let Some(head) = HEAD_TO_REMOVE.take() {
        std::fs::remove_file(head).unwrap();
    }
}

struct NoRuns;
#[async_trait::async_trait]
impl broca_module::executor::RunExecutor for NoRuns {}

struct NoDoor;
#[async_trait::async_trait]
impl SessionDoor for NoDoor {
    async fn durable_offset(&self, _: &str) -> Result<u64, SessionDoorError> {
        unreachable!("a busy probe does not contact the door")
    }
    async fn digest(
        &self,
        _: &str,
        _: u64,
    ) -> Result<broca_subc::session_door::DoorDigest, SessionDoorError> {
        unreachable!("a busy probe does not contact the door")
    }
    async fn read_stream(
        &self,
        _: &str,
        _: u64,
    ) -> Result<broca_subc::session_door::DoorPage, SessionDoorError> {
        unreachable!("a busy probe does not contact the door")
    }
    async fn export(&self, _: &str, _: &[u8]) -> Result<(), SessionDoorError> {
        unreachable!("a busy probe does not contact the door")
    }
    async fn read(&self, _: &str, _: u64, _: &str) -> Result<DoorRead, SessionDoorError> {
        unreachable!("a busy probe does not contact the door")
    }
}

fn driver_over(root: PathBuf, runtime: StoreRuntime, door: Arc<dyn SessionDoor>) -> Driver {
    Driver {
        registry: LineageRegistry::new(Arc::new(DefaultOpener::new(
            Arc::new(broca_core::FileLeaseStore::new(root.join("leases"))),
            Arc::new(NoRuns),
            Arc::new(StoreSlot::loaded(Arc::new(runtime))),
        ))),
        root,
        index: Arc::new(broca_store::SqliteStore::open_in_memory().unwrap()),
        door,
        streams: Default::default(),
    }
}

/// A door that has never seen the session.
struct EmptyDoor;
#[async_trait::async_trait]
impl SessionDoor for EmptyDoor {
    async fn durable_offset(&self, _: &str) -> Result<u64, SessionDoorError> {
        Ok(0)
    }
    async fn digest(
        &self,
        _: &str,
        _: u64,
    ) -> Result<broca_subc::session_door::DoorDigest, SessionDoorError> {
        unreachable!("an empty door has nothing to digest")
    }
    async fn read_stream(
        &self,
        _: &str,
        _: u64,
    ) -> Result<broca_subc::session_door::DoorPage, SessionDoorError> {
        unreachable!("an empty door has nothing to read")
    }
    async fn export(&self, _: &str, _: &[u8]) -> Result<(), SessionDoorError> {
        unreachable!("planning admits nothing")
    }
    async fn read(&self, _: &str, _: u64, _: &str) -> Result<DoorRead, SessionDoorError> {
        unreachable!("a source reads no cut")
    }
}

/// The records of a chat with one finished turn, whose setup parts are put into `backend`. The
/// checks of a move need them: a chat without any record has no time of its last activity.
async fn finished_turn(backend: &LocalBackend, deployment: &DeploymentKey) -> Vec<Record> {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../tests/agent_data/fixtures/finished.json"
    ))
    .unwrap();
    let bytes = |hex: &Value| -> Vec<u8> {
        let hex = hex.as_str().unwrap();
        (0..hex.len())
            .step_by(2)
            .map(|at| u8::from_str_radix(&hex[at..at + 2], 16).unwrap())
            .collect()
    };
    let records: Vec<Record> = fixture["records"]
        .as_array()
        .unwrap()
        .iter()
        .map(|record| {
            let kind = u32::try_from(record["kind"].as_u64().unwrap()).unwrap();
            Record::decode(kind, &bytes(&record["body"])).unwrap()
        })
        .collect();
    let key = deployment.setup_key_for(deployment.new_sessions()).unwrap();
    let setup = SetupStore::new(backend, &key);
    let parts = fixture["parts"].as_array().unwrap();
    let named = records.iter().find_map(|record| match record {
        Record::SetupStub(stub) => Some(&stub.parts),
        _ => None,
    });
    for part in named.unwrap() {
        let stored = parts
            .iter()
            .find(|stored| bytes(&stored[0]) == part.digest.0);
        let (put, _) = setup
            .put(part.kind, &bytes(&stored.unwrap()[1]))
            .await
            .unwrap();
        assert_eq!(put.digest, part.digest);
    }
    records
}

/// Only `prepare` writes an export with the move's checks. The later steps send and compare that
/// one, so they don't read the whole chat again for checks that nobody looks at.
#[tokio::test]
async fn only_prepare_works_out_the_checks_of_a_move() {
    let root = broca_test_support::scratch_root().join("agent-data-move-checks");
    std::fs::create_dir(&root).unwrap();
    let key = DeploymentKey::new(7, &[4; 32]);
    let runtime = StoreRuntime::open(&root, key, Arc::new(NoRuns), Duration::from_secs(60))
        .await
        .unwrap();
    let session = BindIdentity::new("/project", "broca", "checked-once");
    let addr = SessionAddr(broca_core::session_addr(&session));
    let backend = LocalBackend::for_state_root(StorageClass::Durable.store_root(&root), &root);
    let mut writer = Session::create(
        &backend,
        addr.clone(),
        store_open::triple(&session),
        runtime.deployment(),
        false,
    )
    .await
    .unwrap();
    let records = finished_turn(&backend, runtime.deployment()).await;
    writer.append(&records, true).await.unwrap();
    writer.close().await.unwrap();
    let driver = driver_over(root, runtime, Arc::new(EmptyDoor));
    let refs = Refs::new(Vec::new()).unwrap();
    let cut = Cut {
        id: "cut",
        refs: &refs,
        others: None,
    };
    let taken = || super::super::snapshot::TAKEN.get();
    let before = taken();
    let prepared = driver.store_plan("ref", &session, cut, Op::Prepare, None);
    let prepared = prepared.await.unwrap().unwrap();
    assert_eq!(taken(), before + 1);
    let runtime = driver.store().unwrap();
    let frame = moves::last_export(&prepared.bytes).unwrap();
    let sent = Export::decode(frame, &addr, runtime.deployment()).unwrap();
    assert!(!sent.checks.is_empty());

    driver
        .cache_stream(cut.id, &prepared, Op::Prepare)
        .await
        .unwrap();
    for op in [Op::Export, Op::Release] {
        let planned = driver.store_plan("ref", &session, cut, op, None);
        let planned = planned.await.unwrap().unwrap();
        assert_eq!(taken(), before + 1, "{op:?}");
        assert_eq!(planned.bytes, prepared.bytes, "{op:?}");
        assert_eq!(planned.digest, prepared.digest, "{op:?}");
    }
}

#[tokio::test]
async fn busy_refuses_when_the_head_disappears_after_the_first_read() {
    let root = broca_test_support::scratch_root().join("agent-data-deleted-head");
    std::fs::create_dir(&root).unwrap();
    let key = DeploymentKey::new(7, &[4; 32]);
    let runtime = StoreRuntime::open(&root, key, Arc::new(NoRuns), Duration::from_secs(60))
        .await
        .unwrap();
    let session = BindIdentity::new("/project", "broca", "expired");
    let addr = SessionAddr(broca_core::session_addr(&session));
    let store_root = StorageClass::Ephemeral.store_root(&root);
    Session::create(
        LocalBackend::for_state_root(&store_root, &root),
        addr.clone(),
        store_open::triple(&session),
        runtime.deployment(),
        false,
    )
    .await
    .unwrap();
    let driver = driver_over(root, runtime, Arc::new(NoDoor));

    // Retention removes the current head first. Delete it after planning has read it but
    // before another lookup can observe the deletion.
    let head = store_root.join("heads").join(&addr.0).join("head");
    HEAD_TO_REMOVE.set(Some(head.clone()));
    let refs = Refs::new(Vec::new()).unwrap();
    let cut = Cut {
        id: "",
        refs: &refs,
        others: None,
    };
    let result = driver
        .store_plan("ref", &session, cut, Op::Busy, None)
        .await;
    assert!(!head.exists(), "head removal hook was not reached");
    let Err(error) = result else {
        panic!("a busy probe should refuse a deleted session");
    };
    assert_eq!(error.code.as_str(), "unavailable");
    assert_eq!(error.message, "Missing");
}

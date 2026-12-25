use super::*;
use broca_module::{
    opener::DefaultOpener,
    store_open::{self, StoreRuntime, StoreSlot},
};
use broca_records::session_storage::StorageClass;
use broca_session_store::keys::DeploymentKey;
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
    let driver = Driver {
        registry: LineageRegistry::new(Arc::new(DefaultOpener::new(
            Arc::new(broca_core::FileLeaseStore::new(root.join("leases"))),
            Arc::new(NoRuns),
            Arc::new(StoreSlot::loaded(Arc::new(runtime))),
        ))),
        root,
        index: Arc::new(broca_store::SqliteStore::open_in_memory().unwrap()),
        door: Arc::new(NoDoor),
        streams: Default::default(),
    };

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

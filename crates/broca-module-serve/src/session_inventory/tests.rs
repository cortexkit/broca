use super::*;
use broca_core::SessionRefIndex;
use broca_module::registry::{ActorHandle, LineageKey, LineageOpener, OpenError, RegistryHandle};
use broca_module::LineageRegistry;
use broca_protocol::BindIdentity;
use rusqlite::{Connection, TransactionBehavior};
use std::sync::atomic::{AtomicUsize, Ordering};

struct NeverOpen;

#[async_trait]
impl LineageOpener for NeverOpen {
    /// A session store whose runtime never opens: this opener keeps no sessions.
    fn store_slot(&self) -> &std::sync::Arc<broca_module::store_open::StoreSlot> {
        static SLOT: std::sync::OnceLock<std::sync::Arc<broca_module::store_open::StoreSlot>> =
            std::sync::OnceLock::new();
        SLOT.get_or_init(|| {
            std::sync::Arc::new(broca_module::store_open::StoreSlot::awaiting_key(
                std::path::Path::new("/nonexistent-broca-test-store"),
                1,
            ))
        })
    }
    async fn open(
        &self,
        _: &LineageKey,
        _: u64,
        _: RegistryHandle,
    ) -> Result<ActorHandle, OpenError> {
        panic!("address resolution must not open an actor")
    }
}

struct Fixture {
    root: PathBuf,
    index: Arc<broca_store::SqliteStore>,
    registry: LineageRegistry,
    inventory: SessionInventory,
}

impl Fixture {
    fn new() -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let root = broca_test_support::scratch_root().join(format!(
            "inventory-readiness-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::SeqCst),
        ));
        std::fs::create_dir_all(&root).unwrap();
        let index = Arc::new(broca_store::SqliteStore::open(root.join("run-index.db")).unwrap());
        let registry = LineageRegistry::new(Arc::new(NeverOpen));
        registry.set_session_address_inventory(index.clone());
        let inventory = SessionInventory::with_inventory(root.clone(), index.clone());
        registry.set_session_inventory_readiness(Arc::new(inventory.clone()));
        Self {
            root,
            index,
            registry,
            inventory,
        }
    }

    fn bind(&self, name: &str) -> BindIdentity {
        BindIdentity::new(self.root.join("project"), "runner", name)
    }

    fn resolve(
        &self,
        name: &str,
    ) -> tokio::task::JoinHandle<Result<BindIdentity, SessionAddressError>> {
        let bind = self.bind(name);
        let registry = self.registry.clone();
        tokio::spawn(async move { registry.resolve_session_address(&bind, None, None).await })
    }
}

async fn waiting(
    observer: &mut watch::Receiver<usize>,
    count: usize,
    bind: &mut tokio::task::JoinHandle<Result<BindIdentity, SessionAddressError>>,
) {
    while *observer.borrow_and_update() < count {
        tokio::select! {
            result = &mut *bind => panic!("bind finished before inventory readiness: {result:?}"),
            changed = observer.changed() => changed.unwrap(),
        }
    }
}

#[tokio::test]
async fn held_migration_serves_known_pairs_and_signals_new_pairs_single_flight() {
    let fixture = Fixture::new();
    let known = fixture.bind("known");
    fixture
        .index
        .record_session(&broca_core::session_addr(&known), &known)
        .unwrap();
    let mut blocker = Connection::open(fixture.root.join("run-index.db")).unwrap();
    let held = blocker
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .unwrap();
    let mut observer = fixture.inventory.inner.waiting.subscribe();
    let mut first = fixture.resolve("new-first");
    waiting(&mut observer, 1, &mut first).await;
    assert_eq!(
        fixture
            .registry
            .resolve_session_address(&known, None, None)
            .await
            .unwrap(),
        known
    );
    let mut second = fixture.resolve("new-second");
    waiting(&mut observer, 2, &mut second).await;
    assert!(!first.is_finished());
    assert!(!second.is_finished());
    assert_eq!(fixture.inventory.inner.attempts.load(Ordering::SeqCst), 1);
    drop(held);
    assert_eq!(first.await.unwrap().unwrap(), new_unscoped("new-first"));
    assert_eq!(second.await.unwrap().unwrap(), new_unscoped("new-second"));
    assert!(
        fixture
            .index
            .session_refs(std::iter::empty())
            .unwrap()
            .complete
    );
}

#[tokio::test]
async fn failed_migration_refuses_new_pairs_and_can_be_retried() {
    let fixture = Fixture::new();
    // A session store whose session folder list can't be read fails the census. Its `heads`
    // folder is a file: listing it fails on every platform, while a missing path below a file
    // reads as an empty store on Windows.
    let heads = broca_records::session_storage::StorageClass::Durable
        .store_root(&fixture.root)
        .join("heads");
    std::fs::create_dir_all(heads.parent().unwrap()).unwrap();
    std::fs::write(&heads, b"not a directory").unwrap();
    let error = fixture.resolve("failed").await.unwrap().unwrap_err();
    assert_eq!(error.code(), "session_address_unavailable");
    assert!(matches!(
        error,
        SessionAddressError::Unavailable(InventoryUnavailable::MigrationFailed(_))
    ));
    std::fs::remove_file(&heads).unwrap();
    assert_eq!(
        fixture.resolve("recovered").await.unwrap().unwrap(),
        new_unscoped("recovered")
    );
    assert_eq!(fixture.inventory.inner.attempts.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn bounded_wait_expires_without_cancelling_shared_migration() {
    let fixture = Fixture::new();
    let mut blocker = Connection::open(fixture.root.join("run-index.db")).unwrap();
    let held = blocker
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .unwrap();
    let mut observer = fixture.inventory.inner.waiting.subscribe();
    let mut bind = fixture.resolve("waited");
    waiting(&mut observer, 1, &mut bind).await;
    tokio::time::pause();
    // Tokio's timer wheel rounds deadlines to milliseconds. Cross the final
    // tick rather than depending on the sub-millisecond instant of pause().
    tokio::time::advance(INVENTORY_READINESS_WAIT + std::time::Duration::from_millis(1)).await;
    assert_eq!(
        bind.await.unwrap(),
        Err(SessionAddressError::Unavailable(
            InventoryUnavailable::WaitExpired
        ))
    );
    drop(held);
    tokio::time::resume();
    fixture.inventory.wait().await.unwrap();
    assert_eq!(fixture.inventory.inner.attempts.load(Ordering::SeqCst), 1);
    assert_eq!(
        fixture.resolve("after-timeout").await.unwrap().unwrap(),
        new_unscoped("after-timeout")
    );
}

#[tokio::test]
async fn a_mid_run_gap_marker_is_repaired_by_the_next_new_pair_bind() {
    let fixture = Fixture::new();
    broca_store::session_refs::migrate(
        &fixture.root.join("run-index.db"),
        &broca_store::session_refs::StoredSessions::new(&fixture.root),
    )
    .unwrap();
    assert_eq!(
        fixture.resolve("first").await.unwrap().unwrap(),
        new_unscoped("first")
    );
    assert_eq!(fixture.inventory.inner.attempts.load(Ordering::SeqCst), 0);
    let marker = fixture
        .root
        .join(broca_core::session_refs::SESSION_PROJECTION_INCOMPLETE);
    std::fs::write(&marker, b"").unwrap();
    assert!(
        !fixture
            .index
            .session_refs(std::iter::empty())
            .unwrap()
            .complete
    );
    assert_eq!(
        fixture.resolve("after-gap").await.unwrap().unwrap(),
        new_unscoped("after-gap")
    );
    assert!(!marker.exists());
    assert!(
        fixture
            .index
            .session_refs(std::iter::empty())
            .unwrap()
            .complete
    );
    assert_eq!(fixture.inventory.inner.attempts.load(Ordering::SeqCst), 1);
}

/// Once the index lost a row, every chat is listed and checked again. An address where nothing
/// is stored any more, or a damaged chat the index already names, doesn't keep the index
/// incomplete, so new chats start again.
#[tokio::test]
async fn a_repair_past_a_missing_folder_and_a_damaged_known_chat_admits_new_chats() {
    let fixture = Fixture::new();
    let heads = broca_records::session_storage::StorageClass::Durable
        .store_root(&fixture.root)
        .join("heads");
    // A chat whose first record isn't written yet: a folder without a head.
    let unfinished = heads.join(broca_core::session_addr(&fixture.bind("unfinished")));
    std::fs::create_dir_all(&unfinished).unwrap();
    assert_eq!(
        fixture.resolve("known").await.unwrap().unwrap(),
        new_unscoped("known")
    );
    std::fs::remove_dir(&unfinished).unwrap();
    let damaged = heads.join(broca_core::session_addr(&new_unscoped("known")));
    std::fs::create_dir(&damaged).unwrap();
    std::fs::write(damaged.join("head"), b"damaged head").unwrap();
    let marker = fixture
        .root
        .join(broca_core::session_refs::SESSION_PROJECTION_INCOMPLETE);
    std::fs::write(&marker, b"").unwrap();

    assert_eq!(
        fixture.resolve("after-repair").await.unwrap().unwrap(),
        new_unscoped("after-repair")
    );
    assert!(!marker.exists());
}

impl Fixture {
    /// Stores a chat, only as far as its index row and its head: a folder with `head`.
    fn stored_head(&self, chat: &BindIdentity, head: &[u8]) -> PathBuf {
        let folder = broca_records::session_storage::StorageClass::Durable
            .store_root(&self.root)
            .join("heads")
            .join(broca_core::session_addr(chat));
        std::fs::create_dir_all(&folder).unwrap();
        std::fs::write(folder.join("head"), head).unwrap();
        folder.join("head")
    }

    fn refs(&self) -> broca_core::SessionRefs {
        self.index.session_refs(std::iter::empty()).unwrap()
    }
}

/// After the index was lost, a chat whose head is damaged for good can't get its row back. Moves
/// go on finding the index incomplete, but new chats start, also after a restart.
#[tokio::test]
async fn a_damaged_chat_the_index_lost_stops_no_new_chat() {
    let mut fixture = Fixture::new();
    fixture.stored_head(&fixture.bind("damaged"), b"damaged head");
    assert_eq!(
        fixture.resolve("new").await.unwrap().unwrap(),
        new_unscoped("new")
    );
    let refs = fixture.refs();
    assert!(!refs.complete, "a move must not take the chat for absent");
    assert!(refs.only_damaged);
    assert_eq!(refs.unreadable, 1);

    // A start checks the chats again, and binds don't wait for it.
    let index =
        Arc::new(broca_store::SqliteStore::open(fixture.root.join("run-index.db")).unwrap());
    let inventory = SessionInventory::with_inventory(fixture.root.clone(), index.clone());
    let registry = LineageRegistry::new(Arc::new(NeverOpen));
    registry.set_session_address_inventory(index.clone());
    registry.set_session_inventory_readiness(Arc::new(inventory.clone()));
    (fixture.index, fixture.registry, fixture.inventory) = (index, registry, inventory);
    assert_eq!(
        fixture.resolve("before the check").await.unwrap().unwrap(),
        new_unscoped("before the check")
    );
    assert_eq!(fixture.inventory.inner.attempts.load(Ordering::SeqCst), 0);
    fixture.inventory.wait().await.unwrap();
    assert_eq!(
        fixture.resolve("after the check").await.unwrap().unwrap(),
        new_unscoped("after the check")
    );
    assert!(!fixture.refs().complete);
}

/// The marker of a failed index write says that some chat may be missing. A check that listed
/// every chat and lacks only damaged ones has made up for that write, so it removes the marker.
/// Moves still find the index incomplete.
#[tokio::test]
async fn a_check_that_lacks_only_a_damaged_chat_removes_the_gap_marker() {
    let fixture = Fixture::new();
    fixture.stored_head(&fixture.bind("damaged"), b"damaged head");
    let marker = fixture
        .root
        .join(broca_core::session_refs::SESSION_PROJECTION_INCOMPLETE);
    std::fs::write(&marker, b"").unwrap();
    assert_eq!(
        fixture.resolve("new").await.unwrap().unwrap(),
        new_unscoped("new")
    );
    assert!(!marker.exists());
    assert_eq!(fixture.inventory.inner.attempts.load(Ordering::SeqCst), 1);
    let refs = fixture.refs();
    assert!(!refs.complete, "a move must not take the chat for absent");
    assert!(refs.only_damaged);
}

/// A check that couldn't list every chat, or couldn't read one that may be whole, leaves the
/// marker of a failed index write, also beside a damaged chat, and new chats stay refused.
#[tokio::test]
async fn a_check_that_missed_a_chat_leaves_the_gap_marker_beside_a_damaged_one() {
    let fixture = Fixture::new();
    fixture.stored_head(&fixture.bind("damaged"), b"damaged head");
    // An earlier check found the damaged chat, and then an index write failed.
    assert!(fixture.resolve("earlier").await.unwrap().is_ok());
    let marker = fixture
        .root
        .join(broca_core::session_refs::SESSION_PROJECTION_INCOMPLETE);
    std::fs::write(&marker, b"").unwrap();
    let ordinary = broca_records::session_storage::StorageClass::Ordinary
        .store_root(&fixture.root)
        .join("heads");
    std::fs::create_dir_all(ordinary.parent().unwrap()).unwrap();
    std::fs::write(&ordinary, b"not a folder").unwrap();
    assert!(fixture.resolve("unlisted").await.unwrap().is_err());
    assert!(marker.exists());

    std::fs::remove_file(&ordinary).unwrap();
    let head = fixture.stored_head(&fixture.bind("unread"), b"");
    std::fs::remove_file(&head).unwrap();
    std::fs::create_dir(&head).unwrap();
    assert_eq!(
        fixture.resolve("unread by now").await.unwrap(),
        Err(SessionAddressError::Unavailable(
            InventoryUnavailable::GapMarker
        ))
    );
    assert!(marker.exists());
}

/// A head that can't be read at the moment may belong to a whole chat, so it refuses new chats
/// until it can be read. Here it is a folder, which no platform reads as a file.
#[tokio::test]
async fn a_head_that_fails_to_be_read_still_refuses_new_chats() {
    let fixture = Fixture::new();
    let head = fixture.stored_head(&fixture.bind("unread"), b"");
    std::fs::remove_file(&head).unwrap();
    std::fs::create_dir(&head).unwrap();
    assert!(matches!(
        fixture.resolve("new").await.unwrap(),
        Err(SessionAddressError::Unavailable(
            InventoryUnavailable::MigrationFailed(_)
        ))
    ));
    assert!(!fixture.refs().only_damaged);

    // Damaged for certain, it stops nobody. Failing again later, it does.
    std::fs::remove_dir(&head).unwrap();
    std::fs::write(&head, b"damaged head").unwrap();
    assert!(fixture.resolve("new").await.unwrap().is_ok());
    std::fs::remove_file(&head).unwrap();
    std::fs::create_dir(&head).unwrap();
    assert!(fixture.resolve("newer").await.unwrap().is_err());
}

/// An app opens the chat it has with the same bind as a new one. When that chat is the damaged
/// one, the bind gets it, under the root another chat of the index shares, not a new root where
/// an empty chat would start.
#[tokio::test]
async fn an_app_that_opens_its_damaged_chat_gets_that_chat_and_no_empty_one() {
    let fixture = Fixture::new();
    let moved_here = |name: &str| BindIdentity::new("/another/computer/project", "runner", name);
    let neighbour = moved_here("neighbour");
    fixture
        .index
        .record_session(&broca_core::session_addr(&neighbour), &neighbour)
        .unwrap();
    let own = moved_here("own");
    let head = fixture.stored_head(&own, b"damaged head");
    assert_eq!(fixture.resolve("own").await.unwrap().unwrap(), own);
    // Its damaged head refuses whatever would start there.
    use broca_session_store::backend::{BackendError, LocalBackend, SessionAddr, SessionBackend};
    let store = LocalBackend::new(
        broca_records::session_storage::StorageClass::Durable.store_root(&fixture.root),
    );
    let address = SessionAddr(broca_core::session_addr(&own));
    assert!(matches!(
        store.write_head(&address, b"empty chat", None, 1).await,
        Err(BackendError::Corrupt(_) | BackendError::Fenced)
    ));
    assert_eq!(std::fs::read(&head).unwrap(), b"damaged head");
    // It has its row now, as a damaged chat the index never lost.
    assert_eq!(
        fixture
            .index
            .session_refs_named("own", 2)
            .unwrap()
            .sessions
            .len(),
        1
    );
    fixture.inventory.wait().await.unwrap();
    assert!(fixture.refs().complete);
}

fn new_unscoped(name: &str) -> BindIdentity {
    BindIdentity::new("broca-unscoped-v1", "runner", name)
}

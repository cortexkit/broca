// Tests of the session store's three class roots: where the opener creates a session, which root
// a session is opened from, and the refusal of a session whose head is in two roots.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use broca_core::FileLeaseStore;
use broca_protocol::BindIdentity;
use broca_records::floor::FEATURE_FLOOR_FILENAME;
use broca_records::session_storage::StorageClass;
use broca_session_store::backend::{LocalBackend, SessionAddr};
use broca_session_store::keys::DeploymentKey;
use broca_session_store::session::Session;

use super::{triple, RootParts, StoreRuntime, StoreSlot};
use crate::executor::RunExecutor;
use crate::opener::DefaultOpener;
use crate::registry::{LineageOpener as _, StoreCreation};
use crate::LineageRegistry;

#[cfg(feature = "test-clock")]
#[path = "store_open_tests/head_fallback.rs"]
mod head_fallback;
#[path = "store_open_tests/history_identity.rs"]
mod history_identity;
#[path = "store_open_tests/open_waits.rs"]
mod open_waits;
#[path = "store_open_tests/outgoing_receipts.rs"]
mod outgoing_receipts;
#[cfg(feature = "test-clock")]
#[path = "store_open_tests/receipt_cache.rs"]
mod receipt_cache;
#[cfg(all(debug_assertions, feature = "test-clock"))]
#[path = "store_open_tests/selected_turn.rs"]
mod selected_turn;

/// An executor for sessions whose tests run nothing.
struct NoRuns;

#[async_trait::async_trait]
impl RunExecutor for NoRuns {}

fn deployment() -> DeploymentKey {
    DeploymentKey::new(1, &[7; 32])
}

fn state_root(name: &str) -> PathBuf {
    let root = broca_test_support::scratch_root()
        .join(format!("store-open-classes-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).unwrap();
    root
}

fn key(root: &Path, name: &str) -> BindIdentity {
    BindIdentity::new(root.join("project"), "runner", name)
}

async fn runtime(root: &Path) -> Arc<StoreRuntime> {
    Arc::new(
        StoreRuntime::open(
            root,
            deployment(),
            Arc::new(NoRuns),
            Duration::from_millis(100),
        )
        .await
        .unwrap(),
    )
}

#[tokio::test]
async fn a_marker_without_a_head_refuses_chat_moves_as_key_unavailable() {
    let root = state_root("marked-address-move");
    let runtime = runtime(&root).await;
    let bind = key(&root, "headless");
    assert!(runtime.check_move(&bind, false).is_ok());

    let class = StorageClass::Durable.store_root(&root);
    let addr = SessionAddr(broca_core::session_addr(&bind));
    std::fs::create_dir_all(class.join("heads").join(&addr.0)).unwrap();
    LocalBackend::new(class)
        .mark_restore_key_absent(&addr)
        .unwrap();
    let error = runtime.check_move(&bind, false).unwrap_err();
    assert!(error.to_string().contains("key_unavailable"), "{error}");
}

#[tokio::test]
async fn only_startup_prepares_recovery_candidate_directories() {
    let root = state_root("setup-only");
    let class_root = StorageClass::Durable.store_root(&root);
    std::fs::create_dir(&class_root).unwrap();
    let _parts = RootParts::new(&class_root, &root, Arc::new(deployment()));
    assert!(!class_root.join("recovery-candidates").exists());

    let _runtime = runtime(&root).await;
    for class in StorageClass::ALL {
        assert!(class.store_root(&root).join("recovery-candidates").is_dir());
    }
}

#[tokio::test]
async fn cold_setup_readers_find_parts_under_the_second_loaded_key() {
    use broca_session_loop::parts::Parts as _;
    use broca_session_store::keys::Cipher;
    use broca_session_store::record::PartKind;
    use broca_session_store::setup::{SetupKey, SetupStore};

    let root = state_root("setup-keys");
    let class_root = StorageClass::Durable.store_root(&root);
    let backend = LocalBackend::for_state_root(&class_root, &root);
    let deployment = Arc::new(deployment());
    let other = DeploymentKey::new(2, &[8; 32]);
    let (encrypted, _) = SetupStore::new(&backend, &other.setup_key())
        .put(PartKind::Tools, b"[9]")
        .await
        .unwrap();
    let (plain, _) = SetupStore::new(&backend, &SetupKey::plain())
        .put(PartKind::Tools, b"[1]")
        .await
        .unwrap();
    deployment.set_granted([1, 2].into());
    assert!(deployment.install(other));

    let parts = RootParts::new(&class_root, &root, deployment);
    let encrypted_reader = parts.for_cipher(Cipher::XChaCha20Poly1305);
    let plain_reader = parts.for_cipher(Cipher::None);
    assert_eq!(
        encrypted_reader.get(&encrypted).unwrap(),
        serde_json::json!([9])
    );
    assert_eq!(plain_reader.get(&plain).unwrap(), serde_json::json!([1]));
    assert!(encrypted_reader.get(&plain).is_err());
    assert!(plain_reader.get(&encrypted).is_err());
}

#[tokio::test]
async fn startup_sweeps_stale_and_orphaned_restart_cache() {
    let root = state_root("cache-evidence");
    let fresh = key(&root, "fresh");
    let stale = key(&root, "stale");
    let orphan = key(&root, "orphan");
    create_in(&root, StorageClass::Durable, &fresh).await;
    create_in(&root, StorageClass::Ephemeral, &stale).await;
    let files = ["evidence", "shapes"].map(|kind| {
        let dir = root.join("restart-cache").join(kind);
        broca_owner_only::create_dir_all(&dir).unwrap();
        let plant = |bind| {
            let path = dir.join(broca_core::session_addr(bind));
            std::fs::write(&path, b"disposable diagnostics").unwrap();
            path
        };
        let paths = [plant(&fresh), plant(&stale), plant(&orphan)];
        std::fs::OpenOptions::new()
            .write(true)
            .open(&paths[1])
            .unwrap()
            .set_modified(std::time::SystemTime::now() - Duration::from_secs(8 * 24 * 60 * 60))
            .unwrap();
        paths
    });
    // A long chat's summary stands however long the chat rests.
    let summaries = root.join("restart-cache/sealed-summaries");
    broca_owner_only::create_dir_all(&summaries).unwrap();
    let [rested, gone] = [&stale, &orphan].map(|bind| {
        let path = summaries.join(broca_core::session_addr(bind));
        std::fs::write(&path, b"a summary").unwrap();
        let file = std::fs::OpenOptions::new().write(true).open(&path).unwrap();
        file.set_modified(std::time::SystemTime::now() - Duration::from_secs(90 * 24 * 60 * 60))
            .unwrap();
        path
    });
    let _runtime = runtime(&root).await;
    assert!(rested.is_file() && !gone.exists());
    for [fresh, stale, orphan] in files {
        assert!(fresh.is_file());
        assert!(!stale.exists(), "{}", stale.display());
        assert!(!orphan.exists(), "{}", orphan.display());
    }
}

/// A module over `root` whose storage `runtime` creates sessions: its opener, and the registry
/// over it.
fn module(
    root: &Path,
    runtime: Arc<StoreRuntime>,
) -> (Arc<DefaultOpener<FileLeaseStore>>, LineageRegistry) {
    module_backing_up(root, runtime, vec!["head".into()])
}

/// [`module`], whose new sessions labelled one of `backup_classes` start in the durable root.
fn module_backing_up(
    root: &Path,
    runtime: Arc<StoreRuntime>,
    backup_classes: Vec<String>,
) -> (Arc<DefaultOpener<FileLeaseStore>>, LineageRegistry) {
    let leases = Arc::new(FileLeaseStore::new(root.join("leases")));
    let retention =
        Arc::new(crate::retention::RetentionService::new(root, leases.clone()).unwrap());
    let opener = Arc::new(
        DefaultOpener::new(
            leases,
            Arc::new(NoRuns),
            std::sync::Arc::new(crate::store_open::StoreSlot::loaded(runtime)),
        )
        .with_backup_classes(backup_classes),
    );
    let registry = LineageRegistry::new(opener.clone());
    registry.set_retention_service(retention);
    (opener, registry)
}

/// Creates the session `key` in the root of `class`, as a session placed there has been.
async fn create_in(root: &Path, class: StorageClass, key: &BindIdentity) {
    drop(
        Session::create(
            LocalBackend::new(class.store_root(root)),
            SessionAddr(broca_core::session_addr(key)),
            triple(key),
            &deployment(),
            false,
        )
        .await
        .unwrap(),
    );
}

#[tokio::test]
async fn the_first_read_repairs_a_closed_sessions_damaged_log() {
    use crate::serve::{ServeHandler, SessionReadRequest};
    use broca_protocol::{ContentBlock, ToolOutput};
    use broca_session_store::backend::MemoryBackend;
    use broca_session_store::record::Record;
    use broca_session_store::session::SessionError;
    use broca_session_store::synthetic::{self, Shape};

    let root = state_root("repair-on-read");
    let key = key(&root, "damaged");
    let addr = SessionAddr(broca_core::session_addr(&key));
    let store = StorageClass::Ordinary.store_root(&root);
    let memory = MemoryBackend::default();
    let mut source = Session::create(&memory, addr.clone(), triple(&key), &deployment(), false)
        .await
        .unwrap();
    let shape = Shape {
        runs: 1,
        calls_per_1000: 1,
        ..Shape::production(4)
    };
    synthetic::write(&mut source, &shape).await.unwrap();
    let records: Vec<_> = source
        .open_log_records()
        .await
        .unwrap()
        .into_iter()
        .map(|(_, mut record)| {
            if let Record::RunStart(start) = &mut record {
                start.compaction_plan_version =
                    Some(broca_core::compaction_v2::conditions::RECORDED_PLAN_VERSION);
            }
            record
        })
        .collect();
    let reply = records
        .iter()
        .position(|record| matches!(record, Record::ToolReply(_)))
        .unwrap();
    assert!(matches!(records[reply + 1], Record::ToolOutcome(_)));
    let later = records[reply + 2..]
        .iter()
        .find(|record| matches!(record, Record::StepStart(_)))
        .unwrap();
    let mid = records[..reply]
        .iter()
        .find_map(|record| match record {
            Record::BatchStart(start) => start.mid.as_deref(),
            _ => None,
        })
        .unwrap();

    let mut session = Session::create(
        LocalBackend::new(&store),
        addr.clone(),
        triple(&key),
        &deployment(),
        false,
    )
    .await
    .unwrap();
    session.append(&records[..reply], true).await.unwrap();
    let (log, from) = session.open_log();
    session
        .append(&records[reply..reply + 2], false)
        .await
        .unwrap();
    let (_, to) = session.open_log();
    session
        .append(std::slice::from_ref(later), false)
        .await
        .unwrap();
    drop(session);

    // The dispatch is synced. Lose the unsynced result and outcome while the next frame is intact.
    let path = store
        .join("logs")
        .join(&addr.0)
        .join(broca_session_store::codec::hex(&log.0));
    let mut bytes = std::fs::read(&path).unwrap();
    bytes[from as usize + 60] ^= 0x40;
    bytes[to as usize - 20] ^= 0x40;
    std::fs::write(path, bytes).unwrap();
    let view = Session::view(
        LocalBackend::new(&store),
        addr.clone(),
        &triple(&key),
        &deployment(),
    )
    .await;
    assert!(matches!(view, Err(SessionError::NeedsRecovery)));

    let (_, registry) = module(&root, runtime(&root).await);
    assert!(registry.slot_state(&key).is_none());
    let page = registry
        .read(SessionReadRequest::new(key.clone(), Some(1), Some(10)))
        .await
        .expect("the read opens a writer and repairs the damaged log");
    assert_eq!(
        page.history_version,
        crate::store_exposure::served_history_version(1)
    );
    assert_eq!(page.messages.len(), 4, "{:?}", page.messages);
    let [results, notice] = &page.messages[2..] else {
        unreachable!()
    };
    assert_eq!(results.mid, mid);
    assert!(
        matches!(results.message.content.as_slice(), [ContentBlock::ToolResult(result)]
        if result.is_error && matches!(&result.output, ToolOutput::Error { message, .. } if message.starts_with("outcome_unknown:"))),
        "{:?}",
        results.message.content
    );
    assert!(
        matches!(notice.message.content.as_slice(), [ContentBlock::Text { text }]
        if text.starts_with("Storage damage removed records"))
    );
    assert_ne!(notice.mid, results.mid);

    let stored = Session::view(
        LocalBackend::new(&store),
        addr,
        &triple(&key),
        &deployment(),
    )
    .await
    .unwrap();
    let entries = stored.entries(3, 2).await.unwrap();
    let facts: Vec<_> = entries
        .iter()
        .map(|entry| entry.state.facts.as_ref().unwrap())
        .collect();
    assert!(facts.iter().all(|facts| facts.native
        && facts.render_tags
        && facts.runner_tag_base.is_none()
        && facts.run_id.as_deref() == Some("run-0000")));
    assert!(facts[0].written_at_ms.is_some());
    assert_eq!(facts[0].written_at_ms, facts[1].written_at_ms);
    assert!(facts[0].notice.is_none());
    assert_eq!(facts[1].notice.as_ref().unwrap().sender, "broca");
    let tagged = stored
        .tagged_entry(u64::MAX)
        .await
        .unwrap()
        .expect("the kept assistant has a base");
    assert_eq!(
        tagged.ordinal, 2,
        "repair entries must not claim a runner tag base"
    );
    assert_eq!(facts[0].tag_base, 6);
    assert_eq!(facts[1].tag_base, 6);
    assert_eq!(
        stored
            .compaction_tagged_entry(7)
            .await
            .unwrap()
            .unwrap()
            .ordinal,
        4
    );
}

#[cfg(feature = "test-clock")]
async fn closed_read_fixture(
    name: &str,
    max_bytes: u64,
) -> (PathBuf, Arc<StoreRuntime>, LineageRegistry, BindIdentity) {
    closed_read_fixture_in(name, max_bytes, StorageClass::Ordinary, None, Vec::new()).await
}

/// The retention clock's time in [`closed_read_fixture_in`]'s state root: later than every
/// record the fixture writes.
#[cfg(feature = "test-clock")]
pub(crate) const FIXTURE_NOW_MS: u64 = 1_800_000_000_000;

/// [`closed_read_fixture`], kept in the root of `class`, whose runs start with `retention_secs`,
/// with `extra` appended. The retention clock reads [`FIXTURE_NOW_MS`].
#[cfg(feature = "test-clock")]
async fn closed_read_fixture_in(
    name: &str,
    max_bytes: u64,
    class: StorageClass,
    retention_secs: Option<u64>,
    extra: Vec<broca_session_store::record::Record>,
) -> (PathBuf, Arc<StoreRuntime>, LineageRegistry, BindIdentity) {
    use broca_session_store::record::Record;
    let root = state_root(name);
    std::fs::write(
        root.join("test-clock"),
        serde_json::json!({"now_ms": FIXTURE_NOW_MS}).to_string(),
    )
    .unwrap();
    let key = key(&root, name);
    let memory = broca_session_store::backend::MemoryBackend::default();
    let addr = SessionAddr(broca_core::session_addr(&key));
    let mut source = Session::create(&memory, addr.clone(), triple(&key), &deployment(), false)
        .await
        .unwrap();
    let mut shape = broca_session_store::synthetic::Shape::production(64);
    shape.runs = 4;
    broca_session_store::synthetic::write(&mut source, &shape)
        .await
        .unwrap();
    let mut records = source.open_log_records().await.unwrap();
    for (_, record) in &mut records {
        if let Record::RunStart(start) = record {
            start.run_choices = Some(serde_json::json!({"config": {
                "tools": [], "tool_choice": {"type": "auto"}, "generation": {},
                "response_format": {"type": "text"}, "context_epoch": 0
            }}));
            if retention_secs.is_some() {
                start.retention_secs = retention_secs;
                start.ts_ms = Some(1_700_000_000_000);
            }
        }
        if let Record::EntryFacts(facts) = record {
            if facts.native {
                Arc::make_mut(facts).sender = None;
            }
        }
    }
    let mut session = Session::create(
        LocalBackend::new(class.store_root(&root)),
        addr,
        triple(&key),
        &deployment(),
        false,
    )
    .await
    .unwrap();
    session
        .append(
            &records
                .into_iter()
                .map(|(_, record)| record)
                .chain(extra)
                .collect::<Vec<_>>(),
            true,
        )
        .await
        .unwrap();
    session.close().await.unwrap();
    let runtime = Arc::new(
        StoreRuntime::open(
            &root,
            deployment(),
            Arc::new(NoRuns),
            Duration::from_secs(600),
        )
        .await
        .unwrap()
        .with_view_bytes_for_test(max_bytes),
    );
    let (_, registry) = module(&root, runtime.clone());
    (root, runtime, registry, key)
}

/// Only a session kept in the ephemeral root can expire, so the expiry check every operation
/// makes reads no log for a session kept anywhere else. It used to load the session's whole
/// view, also for a running session whose actor then served the operation itself.
#[cfg(feature = "test-clock")]
#[tokio::test]
async fn the_expiry_check_reads_no_log_outside_the_ephemeral_root() {
    use std::sync::atomic::Ordering;
    let (root, runtime, registry, key) =
        closed_read_fixture("expiry-reads", crate::store_reads::ViewCache::MAX_BYTES).await;
    runtime.log_reads.store(0, Ordering::Relaxed);
    for _ in 0..3 {
        registry.check_expired(&key, None).await.unwrap();
    }
    assert_eq!(runtime.log_reads.load(Ordering::Relaxed), 0);
    drop(registry);
    drop(runtime);
    std::fs::remove_dir_all(root).unwrap();
}

#[cfg(feature = "test-clock")]
#[tokio::test]
async fn cached_closed_pages_read_the_log_once() {
    use crate::serve::ServeHandler;
    use std::sync::atomic::Ordering;
    let (root, runtime, registry, key) =
        closed_read_fixture("cached-pages", crate::store_reads::ViewCache::MAX_BYTES).await;
    runtime.log_reads.store(0, Ordering::Relaxed);
    runtime.checkpoint_frame_reads.store(0, Ordering::Relaxed);
    for from in [1, 8, 15, 1] {
        let page = registry
            .read(crate::serve::SessionReadRequest::new(
                key.clone(),
                Some(from),
                Some(7),
            ))
            .await
            .unwrap();
        assert_eq!(page.messages.len(), 7);
        assert_eq!(
            runtime.log_reads.load(Ordering::Relaxed),
            1,
            "page from {from}"
        );
        // The view's stream head takes the checkpoint back from the log's first frame, once.
        assert_eq!(
            runtime.checkpoint_frame_reads.load(Ordering::Relaxed),
            1,
            "page from {from}"
        );
        assert!(registry.slot_state(&key).is_none());
    }
    eprintln!("cached closed session.read: pages=4 log_reads=1 checkpoint_frame_reads=1");
    drop(registry);
    drop(runtime);
    std::fs::remove_dir_all(root).unwrap();
}

/// A closed session's head is kept by the position it was built at: asking again reads no log,
/// even when the session's view is too large to keep, as apps watching a closed chat ask for its
/// head every 30 seconds. A write moves the session, and its head is built again.
#[cfg(feature = "test-clock")]
#[tokio::test]
async fn a_closed_sessions_head_reads_its_log_once_per_position() {
    use crate::serve::ServeHandler;
    use broca_session_store::record::Record;
    use std::sync::atomic::Ordering;
    // No view fits the cache, so only a kept head can spare a read.
    let (root, runtime, registry, key) = closed_read_fixture("kept-heads", 1).await;
    let scope = broca_protocol::SendScope::default();
    runtime.log_reads.store(0, Ordering::Relaxed);
    let first = registry.head_for(&key, None, &scope).await.unwrap();
    assert_eq!(
        runtime.views().memory(|_| 0).loads_by_reason.unwrap()["session.head.cold"].loads,
        1,
        "a genuinely cold head still needs to replay the log"
    );
    let read = runtime.log_reads.load(Ordering::Relaxed);
    assert!(read > 0, "the first head reads the log");
    assert_eq!(registry.head_for(&key, None, &scope).await.unwrap(), first);
    assert_eq!(
        runtime.log_reads.load(Ordering::Relaxed),
        read,
        "a repeat at the same position reads no log"
    );

    let mut session = Session::load(
        LocalBackend::new(StorageClass::Ordinary.store_root(&root)),
        SessionAddr(broca_core::session_addr(&key)),
        &triple(&key),
        &deployment(),
    )
    .await
    .unwrap();
    let records = session.open_log_records().await.unwrap();
    let last = |pick: fn(&Record) -> Option<Record>| {
        records
            .iter()
            .rev()
            .find_map(|(_, record)| pick(record))
            .unwrap()
    };
    let (Record::RunStart(mut start), Record::RunEnd(mut end)) = (
        last(|record| matches!(record, Record::RunStart(_)).then(|| record.clone())),
        last(|record| matches!(record, Record::RunEnd(_)).then(|| record.clone())),
    ) else {
        unreachable!()
    };
    start.run_id = "later".into();
    end.run_id = "later".into();
    session
        .append(&[Record::RunStart(start), Record::RunEnd(end)], true)
        .await
        .unwrap();
    session.close().await.unwrap();
    let moved = registry.head_for(&key, None, &scope).await.unwrap();
    assert_eq!(moved.last_run_state.unwrap().run_id, "later");
    assert!(runtime.log_reads.load(Ordering::Relaxed) > read);
    drop(registry);
    drop(runtime);
    std::fs::remove_dir_all(root).unwrap();
}

/// Ten years, in seconds: retention that keeps a fixture's session well past its clock.
#[cfg(feature = "test-clock")]
const TEN_YEARS: u64 = 10 * 365 * 24 * 60 * 60;

/// Moves the retention clock of `registry`'s module to `now_ms`.
#[cfg(feature = "test-clock")]
fn advance_clock(root: &Path, registry: &LineageRegistry, now_ms: u64) {
    std::fs::write(
        root.join("test-clock"),
        serde_json::json!({"now_ms": now_ms}).to_string(),
    )
    .unwrap();
    let retention = registry.handle().retention_service().unwrap();
    assert!(retention.clock.refresh().unwrap());
}

/// A closed session in the ephemeral root keeps its head as one kept elsewhere does, while its
/// deadline at its position hasn't come: asking again reads no log, even when its view is too
/// large to keep, since its deadline there is kept too. Once the deadline comes, the kept head
/// isn't served: the read refuses the session as expired, as every other read does.
#[cfg(feature = "test-clock")]
#[tokio::test]
async fn a_closed_ephemeral_sessions_head_reads_its_log_once_per_position() {
    use crate::serve::ServeHandler;
    use std::sync::atomic::Ordering;
    // No view fits the cache, so only a kept head can spare a read.
    let (root, runtime, registry, key) = closed_read_fixture_in(
        "kept-ephemeral-heads",
        1,
        StorageClass::Ephemeral,
        Some(TEN_YEARS),
        Vec::new(),
    )
    .await;
    let scope = broca_protocol::SendScope::default();
    runtime.log_reads.store(0, Ordering::Relaxed);
    let first = registry.head_for(&key, None, &scope).await.unwrap();
    let read = runtime.log_reads.load(Ordering::Relaxed);
    assert!(read > 0, "the first head reads the log");
    assert_eq!(registry.head_for(&key, None, &scope).await.unwrap(), first);
    assert_eq!(
        runtime.log_reads.load(Ordering::Relaxed),
        read,
        "a repeat at the same position reads no log"
    );

    advance_clock(&root, &registry, FIXTURE_NOW_MS + 2 * TEN_YEARS * 1_000);
    let expired = registry.head_for(&key, None, &scope).await;
    assert!(
        matches!(expired, Err(crate::serve::ServeError::Expired { .. })),
        "{expired:?}"
    );
    drop(registry);
    drop(runtime);
    std::fs::remove_dir_all(root).unwrap();
}

/// The expiry check every operation makes decides a closed session's deadline by the rule
/// retention's pass deletes it by. A storage policy its owner froze replaces the older retention
/// seconds, so a session kept forever is still read once those seconds have passed. A release
/// ends any policy, and a session it made due reads as not there at all, before the pass
/// deletes it as after, while one the older seconds made due reads as expired.
#[cfg(feature = "test-clock")]
#[tokio::test]
async fn the_expiry_check_decides_by_the_rule_retention_deletes_by() {
    use crate::registry::OpenError;
    use broca_session_store::record::{Record, Retention, RetentionEvent};
    use cortexkit_role_llm_runner::session_retention::{Keep, RetentionPolicy};
    const AT_MS: u64 = 1_700_000_000_000;
    let fixture = |name: &'static str, retention_secs: Option<u64>, extra: Vec<Record>| {
        closed_read_fixture_in(
            name,
            crate::store_reads::ViewCache::MAX_BYTES,
            StorageClass::Ephemeral,
            retention_secs,
            extra,
        )
    };

    let forever = RetentionPolicy::new(Keep::forever(), 0, false, false);
    let (root, runtime, registry, key) = fixture(
        "expiry-forever",
        Some(1),
        vec![Record::Retention(Retention {
            event: RetentionEvent::Set,
            at_ms: AT_MS,
            policy: Some(serde_json::to_value(forever).unwrap()),
        })],
    )
    .await;
    let kept = registry.check_expired(&key, None).await;
    assert!(kept.is_ok(), "a session kept forever: {kept:?}");
    assert_eq!(registry.sweep_once(FIXTURE_NOW_MS).await.unwrap(), 0);
    drop(registry);
    drop(runtime);
    std::fs::remove_dir_all(root).unwrap();

    let days = RetentionPolicy::new(Keep::days(1), 0, false, false);
    let ended_by = [
        (
            "expiry-released",
            Retention {
                event: RetentionEvent::Released,
                at_ms: AT_MS,
                policy: None,
            },
        ),
        (
            "expiry-days",
            Retention {
                event: RetentionEvent::Set,
                at_ms: AT_MS,
                policy: Some(serde_json::to_value(days).unwrap()),
            },
        ),
    ];
    for (name, retention) in ended_by {
        let (root, runtime, registry, key) =
            fixture(name, None, vec![Record::Retention(retention)]).await;
        for swept in [false, true] {
            if swept {
                assert_eq!(registry.sweep_once(FIXTURE_NOW_MS).await.unwrap(), 1);
            }
            let gone = registry.check_expired(&key, None).await;
            assert!(
                matches!(gone, Err(OpenError::UnknownSession)),
                "{name}, swept: {swept}: {gone:?}"
            );
        }
        drop(registry);
        drop(runtime);
        std::fs::remove_dir_all(root).unwrap();
    }

    let (root, runtime, registry, key) = fixture("expiry-legacy", Some(1), Vec::new()).await;
    for swept in [false, true] {
        if swept {
            assert_eq!(registry.sweep_once(FIXTURE_NOW_MS).await.unwrap(), 1);
        }
        let expired = registry.check_expired(&key, None).await;
        assert!(
            matches!(expired, Err(OpenError::Expired { .. })),
            "a session past its retention seconds, swept: {swept}: {expired:?}"
        );
    }
    drop(registry);
    drop(runtime);
    std::fs::remove_dir_all(root).unwrap();
}

/// A read of a closed session finds the root the session is kept in and reads where its head
/// stands once, and passes both down, as does a `session.head` the kept heads can't answer: each
/// probe is a head read and its authentication, and the root a few file checks, the floor of
/// every poll of a closed session.
#[cfg(feature = "test-clock")]
#[tokio::test]
async fn a_closed_read_probes_the_session_once() {
    use std::sync::atomic::Ordering;
    let (root, runtime, registry, key) =
        closed_read_fixture("one-probe", crate::store_reads::ViewCache::MAX_BYTES).await;
    let page = || {
        runtime.read(
            &registry,
            &key,
            crate::store_reads::query::Page(Default::default()),
        )
    };
    // The first page loads the view, which the rest are served from.
    page().await.unwrap().unwrap().expect("first page");
    let probes = || {
        (
            runtime.class_probes.swap(0, Ordering::Relaxed),
            runtime.head_reads.swap(0, Ordering::Relaxed),
        )
    };
    probes();
    page().await.unwrap().unwrap().expect("cached page");
    assert_eq!(probes(), (1, 1), "a page of a closed session");
    let scope = broca_protocol::SendScope::default();
    let head = || crate::store_head::serve_head(&registry, &runtime, &key, None, &scope);
    head().await.unwrap();
    assert_eq!(probes(), (1, 1), "a head no kept head answers");
    head().await.unwrap();
    assert_eq!(probes(), (1, 1), "a head a kept head answers");
    drop(registry);
    drop(runtime);
    std::fs::remove_dir_all(root).unwrap();
}

/// Authorizing a read of a closed session whose head is kept reads no log, as the head itself
/// doesn't, even when the session's view is too large to keep: a UI polling a closed chat's head
/// is authorized before every poll. The answer is the one a load of the session gives.
#[cfg(feature = "test-clock")]
#[tokio::test]
async fn authorizing_a_read_of_a_kept_head_reads_no_log() {
    use crate::serve::ServeHandler;
    use std::sync::atomic::Ordering;
    // No view fits the cache, so only the kept head can spare a read.
    let (root, runtime, registry, key) = closed_read_fixture("kept-head-auth", 1).await;
    let accesses = [
        crate::reader_admission::ReadAccess {
            principal: None,
            op: "session.head".into(),
            send: None,
            run: None,
        },
        crate::reader_admission::ReadAccess {
            principal: Some(broca_protocol::BindPrincipal::Direct),
            op: "session.read".into(),
            send: None,
            run: None,
        },
        crate::reader_admission::ReadAccess {
            principal: Some(broca_protocol::BindPrincipal::Reserved {
                module_id: "another".into(),
            }),
            op: "run.status".into(),
            send: None,
            run: None,
        },
    ];
    let mut loaded = Vec::new();
    for access in &accesses {
        loaded.push(format!(
            "{:?}",
            registry.authorize_session_read(&key, access).await
        ));
    }
    let scope = broca_protocol::SendScope::default();
    registry.head_for(&key, None, &scope).await.unwrap();
    runtime.log_reads.store(0, Ordering::Relaxed);
    for (access, loaded) in accesses.iter().zip(&loaded) {
        assert_eq!(
            &format!("{:?}", registry.authorize_session_read(&key, access).await),
            loaded,
            "{access:?}"
        );
    }
    assert_eq!(runtime.log_reads.load(Ordering::Relaxed), 0);
    drop(registry);
    drop(runtime);
    std::fs::remove_dir_all(root).unwrap();
}

#[cfg(feature = "test-clock")]
const PAUSED_RESUME_MS: u64 = 4_000_000_000_000;

#[cfg(feature = "test-clock")]
#[path = "store_open_tests/authorization.rs"]
mod authorization;

#[cfg(feature = "test-clock")]
#[path = "store_open_tests/parked_status.rs"]
mod parked_status;

#[cfg(all(debug_assertions, feature = "test-clock"))]
#[path = "store_open_tests/queue_reads.rs"]
mod queue_reads;

#[cfg(feature = "test-clock")]
pub(crate) async fn paused_closed_read_fixture(
    name: &str,
) -> (PathBuf, Arc<StoreRuntime>, LineageRegistry, BindIdentity) {
    paused_closed_read_fixture_until(name, PAUSED_RESUME_MS).await
}

#[cfg(feature = "test-clock")]
async fn paused_closed_read_fixture_until(
    name: &str,
    resume_ms: u64,
) -> (PathBuf, Arc<StoreRuntime>, LineageRegistry, BindIdentity) {
    use broca_records::record::AccountLimitPause;
    use broca_session_store::record::{Pause, Record};

    // A view is too large to retain, so any read that needs it must load the log again.
    let (root, runtime, registry, key) = closed_read_fixture(name, 1).await;
    let mut session = Session::load(
        LocalBackend::new(StorageClass::Ordinary.store_root(&root)),
        SessionAddr(broca_core::session_addr(&key)),
        &triple(&key),
        &deployment(),
    )
    .await
    .unwrap();
    let mut start = session
        .operations
        .run
        .as_ref()
        .unwrap()
        .start
        .clone()
        .unwrap();
    start.run_id = "paused".into();
    start.submission_id = None;
    start.send_id = None;
    let paused_at_ms = FIXTURE_NOW_MS.min(resume_ms.saturating_sub(1));
    let limit = AccountLimitPause {
        failed_step: broca_protocol::StepId(1),
        failed_attempt_seq: 1,
        attempt_id: None,
        attempt: 1,
        paused_at_ms,
        observed_at_ms: paused_at_ms,
        auth_method: "oauth".into(),
        credential_id: "oauth:openai:fixture".into(),
        credential_ref: None,
        account_ref: None,
        disposition: broca_protocol::provider::AccountLimitDisposition::ACCOUNT,
        resets_at_ms: Some(resume_ms),
        retry_after_secs: None,
        resume_not_before_ms: resume_ms,
        request_body_len: 0,
        request_body_sha256: String::new(),
        selection_round: 0,
        next_routing_check_ms: None,
    };
    session
        .append(
            &[
                Record::RunStart(Box::new(start)),
                Record::Pause(Pause {
                    run_id: "paused".into(),
                    reason: broca_protocol::PauseReason::AccountLimit,
                    ts_ms: Some(paused_at_ms),
                    error: None,
                    account_limit: Some(serde_json::to_value(limit).unwrap().into()),
                    spend_limit: None,
                    unsettled: None,
                    routing_admission: None,
                }),
            ],
            true,
        )
        .await
        .unwrap();
    session.close().await.unwrap();
    (root, runtime, registry, key)
}

#[cfg(feature = "test-clock")]
#[tokio::test]
async fn repeated_closed_paused_heads_load_no_view_and_match_fresh_bytes() {
    use crate::store_reads::query;
    use std::sync::atomic::Ordering;

    for (name, resume_ms, next_ms) in [
        (
            "paused-head-future",
            PAUSED_RESUME_MS,
            Some(PAUSED_RESUME_MS),
        ),
        ("paused-head-expired", 1_600_000_000_000, None),
    ] {
        let (root, runtime, registry, key) =
            paused_closed_read_fixture_until(name, resume_ms).await;
        let scope = broca_protocol::SendScope::default();
        let read = || crate::store_head::serve_head(&registry, &runtime, &key, None, &scope);
        let first = read().await.unwrap();
        let last = first.last_run_state.as_ref().unwrap();
        assert_eq!(last.state, "paused");
        assert_eq!(last.reason.as_deref(), Some("account_limit"));
        assert_eq!(last.resume_not_before_ms, Some(resume_ms));
        assert_eq!(last.awaits.as_ref().unwrap().next_ms, next_ms);
        assert!(registry.slot_state(&key).is_none());
        let loads = || runtime.views().memory(|_| 0).loads;
        let before = loads();
        let log_reads = runtime.log_reads.load(Ordering::Relaxed);
        let mut repeated = None;
        for _ in 0..3 {
            let reply = read().await.unwrap();
            assert_eq!(
                serde_json::to_vec(&reply).unwrap(),
                serde_json::to_vec(&first).unwrap()
            );
            repeated = Some(reply);
        }
        assert_eq!(
            loads(),
            before,
            "{name}: repeated heads loaded the whole view"
        );
        assert_eq!(runtime.log_reads.load(Ordering::Relaxed), log_reads);
        let Some(Ok(fresh)) = runtime.read(&registry, &key, query::Head).await.unwrap() else {
            panic!("{name}: a fresh view must answer");
        };
        assert!(
            loads() > before,
            "the comparison must come from a whole view"
        );
        let repeated = repeated.unwrap();
        let expected =
            crate::store_head::finish_head(&registry, &runtime, &key, *fresh, None, &scope).await;
        assert!(expected.sealed_formats.is_some());
        assert_eq!(
            serde_json::to_vec(&repeated).unwrap(),
            serde_json::to_vec(&expected).unwrap()
        );
        drop(registry);
        drop(runtime);
        std::fs::remove_dir_all(root).unwrap();
    }
}

#[cfg(feature = "test-clock")]
#[tokio::test]
async fn authorizing_a_read_of_a_closed_paused_session_reads_no_log() {
    use crate::serve::ServeHandler;
    use std::sync::atomic::Ordering;

    let (root, runtime, registry, key) = paused_closed_read_fixture("paused-head-auth").await;
    let accesses = [
        crate::reader_admission::ReadAccess {
            principal: Some(broca_protocol::BindPrincipal::Direct),
            op: "session.head".into(),
            send: None,
            run: None,
        },
        crate::reader_admission::ReadAccess {
            principal: Some(broca_protocol::BindPrincipal::Reserved {
                module_id: "another".into(),
            }),
            op: "session.read".into(),
            send: None,
            run: None,
        },
    ];
    let mut from_log = Vec::new();
    for access in &accesses {
        from_log.push(format!(
            "{:?}",
            registry.authorize_session_read(&key, access).await
        ));
    }
    let head = registry
        .head_for(&key, None, &Default::default())
        .await
        .unwrap();
    assert_eq!(head.last_run_state.unwrap().state, "paused");
    assert!(registry.open_handle(&key).is_none());

    let loads = || runtime.views().memory(|_| 0).loads.unwrap();
    let before = loads();
    assert!(runtime.log_reads.swap(0, Ordering::Relaxed) > 0);
    for (access, from_log) in accesses.iter().zip(from_log) {
        assert_eq!(
            format!("{:?}", registry.authorize_session_read(&key, access).await),
            from_log,
            "{access:?}"
        );
    }
    assert_eq!(runtime.log_reads.load(Ordering::Relaxed), 0);
    assert_eq!(loads(), before, "read authorization must not load a view");
    let views = runtime.views().memory(|_| 0);
    assert!(!views
        .loads_by_reason
        .unwrap()
        .contains_key("authorization.read"));
    let kept = runtime.heads().counts();
    assert_eq!(kept.held.entries, 1);
    let authorization = registry
        .memory_report()
        .await
        .kept_heads
        .unwrap()
        .authorization
        .unwrap();
    assert_eq!(authorization.entries, 1);
    assert!(authorization.estimated_bytes > 0);
    drop(registry);
    drop(runtime);
    std::fs::remove_dir_all(root).unwrap();
}

#[cfg(feature = "test-clock")]
#[tokio::test]
async fn stored_read_future_stays_small() {
    fn future_bytes<F: std::future::Future>(_: impl FnOnce() -> F) -> usize {
        std::mem::size_of::<F>()
    }
    let root = state_root("read-future-size");
    let runtime = runtime(&root).await;
    let (_, registry) = module(&root, runtime.clone());
    let key = key(&root, "size");
    let bytes = future_bytes(|| {
        runtime.read_inner(
            &registry,
            &key,
            crate::store_reads::StoreReadRequest::Page(Default::default()),
            None,
            None,
            (false, None),
        )
    });
    eprintln!("stored read future bytes={bytes}");
    assert!(bytes < 20 * 1024, "stored read future uses {bytes} bytes");
    drop(registry);
    drop(runtime);
    std::fs::remove_dir_all(root).unwrap();
}

#[cfg(feature = "test-clock")]
#[tokio::test]
async fn a_failed_cached_head_does_not_hide_a_stale_history_version() {
    use crate::serve::{ServeError, ServeHandler, SessionReadRequest};
    use broca_session_store::record::Record;

    let (root, runtime, registry, key) = closed_read_fixture(
        "failed-cached-head",
        crate::store_reads::ViewCache::MAX_BYTES,
    )
    .await;
    let mut session = Session::load(
        LocalBackend::new(StorageClass::Ordinary.store_root(&root)),
        SessionAddr(broca_core::session_addr(&key)),
        &triple(&key),
        &deployment(),
    )
    .await
    .unwrap();
    let records = session.open_log_records().await.unwrap();
    let mut start = records
        .iter()
        .rev()
        .find_map(|(_, record)| match record {
            Record::RunStart(start) => Some(start.clone()),
            _ => None,
        })
        .unwrap();
    let mut end = records
        .iter()
        .rev()
        .find_map(|(_, record)| match record {
            Record::RunEnd(end) => Some(end.clone()),
            _ => None,
        })
        .unwrap();
    start.run_id = "invalid-control-error".into();
    end.run_id = start.run_id.clone();
    end.reason = broca_protocol::RunFinishReason::Error;
    end.usage = None;
    // The storage fold retains opaque error JSON, but control projection requires a
    // ProviderError. This leaves a readable snapshot with a genuinely failing stream head.
    end.error = Some(serde_json::json!("not a ProviderError").into());
    session
        .append(&[Record::RunStart(start), Record::RunEnd(end)], true)
        .await
        .unwrap();
    session.close().await.unwrap();
    let view = runtime.current_view(&key).await.unwrap().unwrap();
    assert!(matches!(
        view.stream_head().await,
        Err(ServeError::Open(
            _,
            Some(broca_protocol::ErrorClass::Permanent)
        ))
    ));
    let mut request = SessionReadRequest::new(key.clone(), Some(1), Some(7));
    request.history_version = Some(0);
    let result = registry.read(request).await;
    assert!(
        matches!(result, Err(ServeError::HistoryChanged)),
        "{result:?}"
    );
    let valid = SessionReadRequest::new(key.clone(), Some(1), Some(7));
    assert!(matches!(registry.read(valid).await,
        Err(ServeError::Open(message, Some(broca_protocol::ErrorClass::Permanent)))
            if message.contains("a run end's error")));
    assert!(registry.slot_state(&key).is_none());
    drop(view);
    drop(registry);
    drop(runtime);
    std::fs::remove_dir_all(root).unwrap();
}

#[cfg(feature = "test-clock")]
#[tokio::test]
async fn uncached_closed_pages_load_once_per_read() {
    use crate::serve::ServeHandler;
    use std::sync::atomic::Ordering;
    let (root, runtime, registry, key) = closed_read_fixture("uncached-pages", 0).await;
    for from in [1, 8, 15, 1] {
        runtime.log_reads.store(0, Ordering::Relaxed);
        runtime.checkpoint_frame_reads.store(0, Ordering::Relaxed);
        let page = registry
            .read(crate::serve::SessionReadRequest::new(
                key.clone(),
                Some(from),
                Some(7),
            ))
            .await
            .unwrap();
        assert_eq!(page.messages.len(), 7);
        assert_eq!(
            runtime.log_reads.load(Ordering::Relaxed),
            1,
            "page from {from}"
        );
        assert_eq!(
            runtime.checkpoint_frame_reads.load(Ordering::Relaxed),
            1,
            "page from {from}"
        );
        assert_eq!(runtime.views.usage(), (0, 0));
        assert!(registry.slot_state(&key).is_none());
    }
    eprintln!(
        "uncached closed session.read: pages=4 log_reads=4 checkpoint_frame_reads=4 (one each per read)"
    );
    drop(registry);
    drop(runtime);
    std::fs::remove_dir_all(root).unwrap();
}

#[cfg(feature = "test-clock")]
#[tokio::test]
async fn raw_sender_pages_reuse_the_stored_position_with_or_without_an_actor() {
    use std::sync::atomic::Ordering;
    let (root, runtime, registry, key) =
        closed_read_fixture("raw-sender-pages", crate::store_reads::ViewCache::MAX_BYTES).await;
    let request =
        serde_json::from_value(serde_json::json!({"form": "raw", "from_ordinal": 1, "limit": 7}))
            .unwrap();
    runtime.log_reads.store(0, Ordering::Relaxed);
    runtime.checkpoint_frame_reads.store(0, Ordering::Relaxed);
    let first = crate::history::read(&registry, &key, &request)
        .await
        .unwrap();
    assert!(first["messages"]
        .as_array()
        .unwrap()
        .iter()
        .any(|entry| entry.get("sender").is_some()));
    assert_eq!(runtime.log_reads.load(Ordering::Relaxed), 1);
    assert_eq!(runtime.checkpoint_frame_reads.load(Ordering::Relaxed), 1);
    assert_eq!(
        first,
        crate::history::read(&registry, &key, &request)
            .await
            .unwrap()
    );
    assert_eq!(runtime.log_reads.load(Ordering::Relaxed), 1);
    assert_eq!(runtime.checkpoint_frame_reads.load(Ordering::Relaxed), 1);
    assert!(registry.slot_state(&key).is_none());

    let handle = registry.actor_for(&key).await.unwrap();
    broca_test_support::wait_until("the actor's control projection serving reads", || async {
        let (reply, answer) = tokio::sync::oneshot::channel();
        handle
            .send(crate::actor::LineageCmd::StoreRead {
                request: Box::new(crate::store_reads::StoreReadRequest::Page(
                    Default::default(),
                )),
                reply,
            })
            .await
            .unwrap_or_else(|_| panic!("the actor stopped before answering a read"));
        match answer.await.unwrap() {
            crate::store_reads::StoreReadOutcome::Served(_) => Ok(()),
            _ => Err("the actor is still preparing its projection".into()),
        }
    })
    .await;
    runtime.log_reads.store(0, Ordering::Relaxed);
    runtime.checkpoint_frame_reads.store(0, Ordering::Relaxed);
    let open = crate::history::read(&registry, &key, &request)
        .await
        .unwrap();
    assert_eq!(open["messages"], first["messages"]);
    // The view the closed pages loaded is still the session's position, and the expiry check no
    // longer loads a view of its own, so the open session's pages read nothing more.
    assert_eq!(
        runtime.log_reads.load(Ordering::Relaxed),
        0,
        "the first page with the actor open reuses the closed pages' view"
    );
    assert_eq!(runtime.checkpoint_frame_reads.load(Ordering::Relaxed), 0);
    for _ in 0..3 {
        assert_eq!(
            open,
            crate::history::read(&registry, &key, &request)
                .await
                .unwrap()
        );
    }
    assert_eq!(
        runtime.log_reads.load(Ordering::Relaxed),
        0,
        "later sender pages reuse the view and its index"
    );
    assert_eq!(runtime.checkpoint_frame_reads.load(Ordering::Relaxed), 0);
    assert_eq!(registry.slot_state(&key), Some("open"));
    eprintln!("raw sender history: closed pages=2 log_reads=1 checkpoint_frame_reads=1; open pages=4 log_reads=0 checkpoint_frame_reads=0");
    // The actor owns files until the registry shuts it down; the shared scratch root reclaims them.
    drop(handle);
    drop(registry);
    drop(runtime);
    let _ = root;
}

/// A registered session that moved to another machine owes this machine no recovery: the boot
/// sweep retires its registration rather than failing on it at every restart.
#[tokio::test]
async fn a_moved_session_retires_its_recovery_candidate() {
    use broca_session_store::backend::SessionBackend as _;
    use broca_session_store::session::moves;
    let root = state_root("moved-candidate");
    let runtime = runtime(&root).await;
    let (_, registry) = module(&root, runtime);
    registry.recover_store_crash_orphans().await.unwrap();
    let key = key(&root, "moved");
    let class = StorageClass::Ordinary;
    let addr = SessionAddr(broca_core::session_addr(&key));
    crate::store_open::recovery::register_candidate(&class.store_root(&root), &addr).unwrap();
    create_in(&root, class, &key).await;
    let store = LocalBackend::new(class.store_root(&root));
    let (_, version) = store.read_head(&addr).await.unwrap().unwrap();
    moves::freeze(&store, &addr, version, "cut", &deployment())
        .await
        .unwrap();
    moves::release(&store, &addr, "cut", "other-machine", None, &deployment())
        .await
        .unwrap();
    let sweep = registry.recover_store_crash_orphans().await.unwrap();
    assert!(sweep.failed.is_empty(), "{sweep:?}");
    assert_eq!((sweep.recovered, sweep.retired), (0, 1), "{sweep:?}");
    assert_eq!(registry.slot_state(&key), None, "the sweep opened no actor");
    assert_eq!(
        registry
            .recover_store_crash_orphans()
            .await
            .unwrap()
            .inspected,
        0
    );
    assert!(registry.stop_and_seal().await);
    std::fs::remove_dir_all(root).unwrap();
}

/// A registered session whose stored state owes recovery nothing is retired by the boot sweep
/// without being opened, and a later sweep has nothing left to inspect.
#[tokio::test]
async fn a_finished_administrative_install_retires_its_recovery_candidate() {
    let root = state_root("installed-candidate");
    let runtime = runtime(&root).await;
    let (_, registry) = module(&root, runtime);
    registry.recover_store_crash_orphans().await.unwrap();
    let key = key(&root, "installed");
    let class = StorageClass::Ordinary;
    crate::store_open::recovery::register_candidate(
        &class.store_root(&root),
        &SessionAddr(broca_core::session_addr(&key)),
    )
    .unwrap();
    create_in(&root, class, &key).await;
    let sweep = registry.recover_store_crash_orphans().await.unwrap();
    assert!(sweep.failed.is_empty(), "{sweep:?}");
    assert_eq!((sweep.recovered, sweep.retired), (0, 1), "{sweep:?}");
    assert_eq!(registry.slot_state(&key), None, "the sweep opened no actor");
    assert_eq!(
        registry
            .recover_store_crash_orphans()
            .await
            .unwrap()
            .inspected,
        0
    );
    assert!(registry.stop_and_seal().await);
    std::fs::remove_dir_all(root).unwrap();
}

/// A new session is placed by one rule: a retention policy places it in the ephemeral class
/// whatever its label, a label in `backup_classes` (`head` by default) in the durable class, and
/// anything else in the ordinary class, and it is created in that class's root. After a restart
/// with another `backup_classes`, a session stays in the root it was created in, and only new
/// sessions follow the new setting. An import is placed durable by the same rule, whatever the
/// setting.
#[tokio::test]
async fn a_new_session_is_placed_by_one_rule() {
    let root = state_root("placement");
    let runtime = runtime(&root).await;
    let (opener, registry) = module(&root, runtime.clone());
    let backup_classes = ["head".to_owned()];
    let cases = [
        (
            "retained-head",
            Some(3600),
            Some("head"),
            StorageClass::Ephemeral,
        ),
        ("retained", Some(3600), None, StorageClass::Ephemeral),
        ("head", None, Some("head"), StorageClass::Durable),
        ("worker", None, Some("worker"), StorageClass::Ordinary),
        ("unlabelled", None, None, StorageClass::Ordinary),
    ];
    for (gen, (name, retention, class, expected)) in cases.into_iter().enumerate() {
        assert_eq!(
            broca_records::session_storage::placement(
                retention.is_some(),
                broca_records::session_storage::selected_for_backup(class, &backup_classes)
            ),
            expected,
            "{name}"
        );
        // The session store, as a send the store actor serves creates the session.
        let stored = key(&root, &format!("store-{name}"));
        let handle = registry.handle();
        handle.mark_store_eligible(&stored, gen as u64 + 1, StoreCreation::Send);
        opener
            .open_with_class(
                &stored,
                gen as u64 + 1,
                handle,
                retention,
                class.map(str::to_owned),
            )
            .await
            .unwrap();
        assert_eq!(runtime.class_of(&stored).unwrap(), Some(expected), "{name}");
    }

    // A module restarted with `head` no longer listed keeps the durable session in the durable
    // root, and creates a new `head` session in the ordinary root.
    let restarted = self::runtime(&root).await;
    let (opener, registry) = module_backing_up(&root, restarted.clone(), Vec::new());
    let held = key(&root, "store-head");
    assert!(opener.store_holding(&held).unwrap().is_some());
    assert_eq!(
        restarted.class_of(&held).unwrap(),
        Some(StorageClass::Durable)
    );
    let fresh = key(&root, "store-fresh-head");
    let handle = registry.handle();
    handle.mark_store_eligible(&fresh, 1, StoreCreation::Send);
    opener
        .open_with_class(&fresh, 1, handle, None, Some("head".into()))
        .await
        .unwrap();
    assert_eq!(
        restarted.class_of(&fresh).unwrap(),
        Some(StorageClass::Ordinary)
    );
    assert_eq!(
        broca_records::session_storage::session_storage_class(
            &root,
            &broca_core::session_addr(&held)
        )
        .unwrap(),
        Some(StorageClass::Durable)
    );
    // An import brings an agent head onto broca: it is durable without a label, even with no
    // backup classes configured, and a retention policy would still place it ephemeral.
    for (gen, (name, retention, expected)) in [
        ("imported", None, StorageClass::Durable),
        ("imported-retained", Some(3600), StorageClass::Ephemeral),
    ]
    .into_iter()
    .enumerate()
    {
        let imported = key(&root, name);
        let handle = registry.handle();
        handle.mark_store_eligible(&imported, gen as u64 + 2, StoreCreation::Import);
        opener
            .open_with_class(&imported, gen as u64 + 2, handle, retention, None)
            .await
            .unwrap();
        assert_eq!(
            restarted.class_of(&imported).unwrap(),
            Some(expected),
            "{name}"
        );
    }
    let _ = std::fs::remove_dir_all(&root);
}

/// A session in each root opens from that root through the opener, and stays there.
#[tokio::test]
async fn a_session_in_each_root_reopens_from_its_root() {
    let root = state_root("reopen");
    for class in StorageClass::ALL {
        create_in(&root, class, &key(&root, class.name())).await;
    }
    let runtime = runtime(&root).await;
    let (_, registry) = module(&root, runtime.clone());
    for class in StorageClass::ALL {
        let session = key(&root, class.name());
        assert_eq!(runtime.class_of(&session).unwrap(), Some(class));
        registry.actor_for(&session).await.unwrap();
        assert_eq!(
            broca_records::session_storage::session_storage_class(
                &root,
                &broca_core::session_addr(&session)
            )
            .unwrap(),
            Some(class),
            "it opened from its own root"
        );
    }
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn record_fields_floor_is_raised_on_startup_before_sessions_are_opened() {
    let root = state_root("old-feature-floor");
    let existing = key(&root, "already-stored");
    create_in(&root, StorageClass::Ordinary, &existing).await;
    let floor = root.join(FEATURE_FLOOR_FILENAME);
    std::fs::write(&floor, "session-storage/v1\n").unwrap();

    let runtime = runtime(&root).await;
    assert_eq!(
        std::fs::read_to_string(&floor).unwrap(),
        "record-fields/v1\nrecord-fields/v2\nrecord-fields/v3\nrecord-fields/v4\nrecord-fields/v7\nrecord-fields/v8\nsession-storage/v1\n",
        "the floor must be on disk before the restarted store opens or writes a session"
    );
    let (opener, registry) = module(&root, runtime.clone());
    registry.actor_for(&existing).await.unwrap();
    let new_session = key(&root, "first-after-restart");
    let handle = registry.handle();
    handle.mark_store_eligible(&new_session, 1, StoreCreation::Send);
    opener
        .open_with_class(&new_session, 1, handle, None, None)
        .await
        .unwrap();
    assert_eq!(
        runtime.class_of(&new_session).unwrap(),
        Some(StorageClass::Ordinary)
    );
    assert!(registry.stop_and_seal().await);
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test]
async fn record_fields_floor_is_raised_on_startup_of_a_move_only_root() {
    let root = state_root("move-only-feature-floor");
    create_in(&root, StorageClass::Ordinary, &key(&root, "already-moved")).await;
    let floor = root.join(FEATURE_FLOOR_FILENAME);
    std::fs::write(&floor, "record-fields/v1\n").unwrap();

    let _runtime = runtime(&root).await;
    assert_eq!(
        std::fs::read_to_string(&floor).unwrap(),
        "record-fields/v1\nrecord-fields/v2\nrecord-fields/v3\nrecord-fields/v4\nrecord-fields/v7\nrecord-fields/v8\n"
    );
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test]
async fn record_fields_floor_is_raised_by_the_first_session_on_a_new_root() {
    let root = state_root("new-feature-floor");
    let floor = root.join(FEATURE_FLOOR_FILENAME);
    let runtime = runtime(&root).await;
    assert!(
        !floor.exists(),
        "startup alone does not raise an empty floor"
    );

    let session = key(&root, "first");
    let (opener, registry) = module(&root, runtime.clone());
    let handle = registry.handle();
    handle.mark_store_eligible(&session, 1, StoreCreation::Send);
    opener
        .open_with_class(&session, 1, handle, None, None)
        .await
        .unwrap();
    assert_eq!(
        runtime.class_of(&session).unwrap(),
        Some(StorageClass::Ordinary)
    );
    assert_eq!(
        std::fs::read_to_string(&floor).unwrap(),
        "record-fields/v1\nrecord-fields/v2\nrecord-fields/v3\nrecord-fields/v4\nrecord-fields/v7\nrecord-fields/v8\nsession-storage/v1\n"
    );
    assert!(registry.stop_and_seal().await);
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test]
async fn record_fields_floor_raise_failure_keeps_the_store_unavailable() {
    use broca_records::floor::io_trace::{traced, Io};
    use broca_session_store::keys::Cipher;

    let root = state_root("failed-feature-floor-raise");
    let existing = key(&root, "already-stored");
    create_in(&root, StorageClass::Ordinary, &existing).await;
    let floor = root.join(FEATURE_FLOOR_FILENAME);
    let prior = "record-fields/v1\nsession-storage/v1\n";
    std::fs::write(&floor, prior).unwrap();

    let slot = StoreSlot::awaiting_key(&root, 1).creating(Cipher::None);
    let setup = super::StoreRuntimeSetup {
        outgoing_receipts: None,
        state_root: root.clone(),
        run_index: None,
        executor: Arc::new(NoRuns),
        idle_ttl: Duration::from_secs(60),
        import_roots: None,
        omp_agent_folders: Default::default(),
        billing: None,
        run_events: None,
        send_states: None,
        part_folders: Vec::new(),
    };
    let (opened, _) = traced(Some(Io::Rename), || {
        futures::executor::block_on(slot.open_without_key(&setup))
    });
    let error = opened.expect_err("a failed floor raise must prevent runtime startup");
    assert!(error.contains("floor crash cut: Rename"), "{error}");
    assert!(slot.runtime().is_none());
    assert!(slot.creating_runtime().is_none());
    assert!(slot.holding(&existing).is_err());
    assert_eq!(std::fs::read_to_string(&floor).unwrap(), prior);
    std::fs::remove_dir_all(root).unwrap();
}

/// A head in two roots is damage: every way of reaching the session refuses it by name, and
/// neither head is touched or preferred.
#[tokio::test]
async fn a_head_in_two_roots_is_refused_by_name() {
    let root = state_root("two-roots");
    let session = key(&root, "twice");
    let address = broca_core::session_addr(&session);
    for class in [StorageClass::Durable, StorageClass::Ordinary] {
        create_in(&root, class, &session).await;
    }
    let heads: Vec<Vec<u8>> = [StorageClass::Durable, StorageClass::Ordinary]
        .into_iter()
        .map(|class| {
            std::fs::read(broca_records::session_storage::session_storage_head(
                &root, class, &address,
            ))
            .unwrap()
        })
        .collect();
    let runtime = runtime(&root).await;
    let (_, registry) = module(&root, runtime.clone());
    // The refusal's text, which names it.
    fn refusal<T>(result: Result<T, impl ToString>) -> String {
        match result {
            Ok(_) => panic!("a session with a head in two roots was served"),
            Err(error) => error.to_string(),
        }
    }
    let named = |error: String| {
        assert!(
            error.contains("conflicting copies of this session"),
            "not refused by name: {error}"
        );
    };
    named(refusal(registry.actor_for(&session).await));
    named(refusal(runtime.holds(&session)));
    named(refusal(runtime.current_view(&session).await));
    named(refusal(
        StoreSlot::loaded(runtime.clone()).holding(&session),
    ));
    for (class, head) in [StorageClass::Durable, StorageClass::Ordinary]
        .into_iter()
        .zip(heads)
    {
        assert_eq!(
            std::fs::read(broca_records::session_storage::session_storage_head(
                &root, class, &address
            ))
            .unwrap(),
            head,
            "the {class} head is untouched"
        );
    }
    let _ = std::fs::remove_dir_all(&root);
}

/// An import's own retention decides where its session is created, through the registry's
/// import route: in the ephemeral root when the import asks for retention, in the durable root
/// otherwise.
#[tokio::test]
async fn an_import_asking_for_retention_creates_its_session_in_the_ephemeral_root() {
    use crate::store_import::{ImportCommand, ImportRoots, StoreCommand, StoreOutcome};
    use sha2::Digest as _;
    let root = state_root("import-retention");
    let runtime = self::runtime(&root).await;
    let (_, registry) = module(&root, runtime.clone());
    let folder = root.join("imports");
    std::fs::create_dir_all(&folder).unwrap();
    let export = serde_json::to_vec(&serde_json::json!({
        "info": {"id": "ses_head"},
        "messages": [
            {"id": "msg_u1", "type": "user", "time": {"created": 1000}, "text": "Hello."},
            {"id": "msg_a1", "type": "assistant", "time": {"created": 2000, "completed": 3000},
             "content": [{"type": "text", "text": "Hi."}]}
        ]
    }))
    .unwrap();
    let core = broca_protocol::BindPrincipal::Reserved {
        module_id: "prefrontal-core".into(),
    };
    for (name, retention, expected) in [
        ("kept", None, StorageClass::Durable),
        ("retained", Some(3_600), StorageClass::Ephemeral),
    ] {
        let path = folder.join(format!("{name}.json"));
        std::fs::write(&path, &export).unwrap();
        let params = serde_json::from_value(serde_json::json!({
            "import_id": name,
            "source": {
                "harness": "opencode2",
                "path": path.display().to_string(),
                "session": "ses_head",
                "sha256": format!("{:x}", sha2::Sha256::digest(&export)),
            },
            "origin": {"kind": "import", "source_ref": "thalamus:ses_head"},
            "retention": retention,
        }))
        .unwrap();
        let session = key(&root, name);
        let outcome = registry
            .route_store_command(
                &session,
                StoreCommand::Import(Box::new(ImportCommand {
                    params,
                    principal: core.clone(),
                    // An import arrives on a route scoped to its owner's head.
                    scope: Some(broca_protocol::SessionScope {
                        owner: core.clone(),
                        scope_ref: format!("head-{name}"),
                        scope_epoch: 1,
                        flow_id: None,
                        sender: None,
                        agent_id: None,
                        run_id: None,
                        agent_id_frozen: false,
                    }),
                    roots: Arc::new(ImportRoots::new(vec![folder.clone()], Some(folder.clone()))),
                    // Now, so the retained session isn't already past its deadline.
                    now_ms: broca_core::clock::epoch_millis().unwrap(),
                })),
            )
            .await
            .unwrap();
        assert!(
            matches!(outcome, StoreOutcome::Imported(_)),
            "{name}: {outcome:?}"
        );
        assert_eq!(
            runtime.class_of(&session).unwrap(),
            Some(expected),
            "{name}"
        );
    }
    let _ = std::fs::remove_dir_all(&root);
}

// Tests of session retention: the rule a session's records decide its deadline by, and the sweep
// deleting an expired session with everything it owns, under its lease.

use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use broca_core::FileLeaseStore;
use broca_protocol::{BindIdentity, PauseReason, RunFinishReason};
use broca_records::session_storage::StorageClass;
use broca_session_loop::queue::{Receipt, SteerReceipt};
use broca_session_store::backend::{LocalBackend, SessionAddr};
use broca_session_store::head::SessionTriple;
use broca_session_store::keys::DeploymentKey;
use broca_session_store::record::{Moved, Pause, QueuedSend, Record, RunEnd, RunStart};
use broca_session_store::session::Session;

use super::store_policy;
use crate::executor::RunExecutor;
use crate::opener::DefaultOpener;
use crate::registry::StoreCreation;
use crate::retention::RetentionService;
use crate::store_open::StoreRuntime;
use crate::LineageRegistry;

#[cfg(feature = "test-clock")]
#[path = "retention_store_tests/closed_bind.rs"]
mod closed_bind;
#[path = "retention_store_tests/closed_view_slots.rs"]
mod closed_view_slots;
#[cfg(feature = "test-clock")]
#[path = "retention_store_tests/cuts.rs"]
mod cuts;
#[path = "retention_store_tests/damaged.rs"]
mod damaged;
#[path = "retention_store_tests/damaged_requests.rs"]
mod damaged_requests;
#[path = "retention_store_tests/folder_retirement.rs"]
mod folder_retirement;
#[cfg(feature = "test-clock")]
#[path = "retention_store_tests/forget.rs"]
mod forget;
#[path = "retention_store_tests/fork_spend.rs"]
mod fork_spend;
#[path = "retention_store_tests/harness_freeze.rs"]
mod harness_freeze;
#[path = "retention_store_tests/jumped_clock.rs"]
mod jumped_clock;
#[path = "retention_store_tests/leaving.rs"]
mod leaving;
#[path = "retention_store_tests/ledger_deadline.rs"]
mod ledger_deadline;
#[path = "retention_store_tests/ledger_position.rs"]
mod ledger_position;
#[path = "retention_store_tests/released_notes.rs"]
mod released_notes;
#[path = "retention_store_tests/spending_card.rs"]
mod spending_card;
#[path = "retention_store_tests/stop_requests.rs"]
mod stop_requests;
#[path = "retention_store_tests/unstarted.rs"]
mod unstarted;

/// An executor for sessions whose tests run nothing.
struct NoRuns;

#[async_trait::async_trait]
impl RunExecutor for NoRuns {}

/// Retention seconds of the sessions these tests seed: a session whose last run ended at
/// `ENDED_MS` expires at `DEADLINE_MS`.
const SECONDS: u64 = 60;
const STARTED_MS: u64 = 1_000;
const ENDED_MS: u64 = 2_000;
const DEADLINE_MS: u64 = ENDED_MS + SECONDS * 1_000;

fn deployment() -> DeploymentKey {
    DeploymentKey::new(1, &[7; 32])
}

fn addr(key: &BindIdentity) -> SessionAddr {
    SessionAddr(broca_core::session_addr(key))
}

fn triple(key: &BindIdentity) -> SessionTriple {
    SessionTriple {
        project_root: key.project_root.display().to_string(),
        harness: key.harness.clone(),
        session: key.session.clone(),
    }
}

/// A module over one state root with both storages, the retention service, and the registry
/// that sweeps.
struct Rig {
    root: PathBuf,
    service: Arc<RetentionService>,
    runtime: Arc<StoreRuntime>,
    registry: LineageRegistry,
    /// Whether another rig, which this one was started over, removes the state root.
    borrowed_root: bool,
}

impl Rig {
    async fn new(name: &str, idle_ttl: Duration) -> Self {
        Self::with_executor(name, idle_ttl, Arc::new(NoRuns)).await
    }

    /// [`Rig::new`], with sessions opened over `executor`.
    async fn with_executor(name: &str, idle_ttl: Duration, executor: Arc<dyn RunExecutor>) -> Self {
        Self::at(Self::folder(name), idle_ttl, executor).await
    }

    /// [`Rig::new`], without an export of what its sessions' runs spend.
    async fn without_billing(name: &str) -> Self {
        let root = Self::folder(name);
        Self::exporting(root, Duration::from_secs(600), Arc::new(NoRuns), false).await
    }

    /// A state root no other rig has: `cargo test` runs all tests in one process, and two of them
    /// may give their rigs one name.
    fn folder(name: &str) -> PathBuf {
        static RIGS: AtomicUsize = AtomicUsize::new(0);
        let rig = RIGS.fetch_add(1, Ordering::Relaxed);
        let root = broca_test_support::scratch_root().join(format!(
            "retention-store-{name}-{}-{rig}",
            std::process::id()
        ));
        std::fs::create_dir_all(&root).unwrap();
        root
    }

    /// The module started over the state root `root` as it is.
    async fn at(root: PathBuf, idle_ttl: Duration, executor: Arc<dyn RunExecutor>) -> Self {
        // The runtime exports spend, as broca's does: only then does owed spend hold a session.
        Self::exporting(root, idle_ttl, executor, true).await
    }

    async fn exporting(
        root: PathBuf,
        idle_ttl: Duration,
        executor: Arc<dyn RunExecutor>,
        exports: bool,
    ) -> Self {
        Self::with_runtime(root, idle_ttl, executor, |runtime| {
            if !exports {
                return runtime;
            }
            let export = Arc::new(broca_store::SqliteStore::open_in_memory().unwrap());
            runtime.with_billing(crate::store_billing::StoreBilling {
                index: export as Arc<dyn broca_core::ExportIndex>,
            })
        })
        .await
    }

    /// The module started over the state root `root`, with its runtime as `set_up` leaves it.
    async fn with_runtime(
        root: PathBuf,
        idle_ttl: Duration,
        executor: Arc<dyn RunExecutor>,
        set_up: impl FnOnce(StoreRuntime) -> StoreRuntime,
    ) -> Self {
        let runtime = StoreRuntime::open(&root, deployment(), executor.clone(), idle_ttl)
            .await
            .unwrap();
        Self::with_opened_runtime(root, executor, set_up(runtime)).await
    }

    async fn with_opened_runtime(
        root: PathBuf,
        executor: Arc<dyn RunExecutor>,
        runtime: StoreRuntime,
    ) -> Self {
        let leases = Arc::new(FileLeaseStore::new(root.join("leases")));
        let service = Arc::new(RetentionService::new(&root, leases.clone()).unwrap());
        let runtime = Arc::new(runtime);
        let opener = Arc::new(DefaultOpener::new(
            leases,
            executor,
            std::sync::Arc::new(crate::store_open::StoreSlot::loaded(runtime.clone())),
        ));
        let registry = LineageRegistry::new(opener);
        registry.set_retention_service(service.clone());
        registry.complete_part_names().await;
        Self {
            root,
            service,
            runtime,
            registry,
            borrowed_root: false,
        }
    }

    fn key(&self, name: &str) -> BindIdentity {
        BindIdentity::new(self.root.join("project"), "broca", name)
    }

    fn ephemeral(&self) -> PathBuf {
        StorageClass::Ephemeral.store_root(&self.root)
    }

    /// Creates the session `key` in the ephemeral root holding `records`. With `seal`, the
    /// session is sealed once, so it has objects (segments, directory and id-index pages) as well
    /// as a log.
    async fn seed(&self, key: &BindIdentity, records: &[Record], seal: bool) {
        self.seed_in(StorageClass::Ephemeral, key, records, seal)
            .await
    }

    /// [`Rig::seed`], in the root of storage class `class`.
    async fn seed_in(
        &self,
        class: StorageClass,
        key: &BindIdentity,
        records: &[Record],
        seal: bool,
    ) {
        let backend = LocalBackend::for_state_root(class.store_root(&self.root), &self.root);
        let mut session = Session::create(&backend, addr(key), triple(key), &deployment(), false)
            .await
            .unwrap();
        if !records.is_empty() {
            session.append(records, true).await.unwrap();
        }
        if seal {
            session.seal(None, ENDED_MS).await.unwrap();
        }
        session.close().await.unwrap();
    }

    fn holds(&self, key: &BindIdentity) -> bool {
        self.runtime.class_of(key).unwrap() == Some(StorageClass::Ephemeral)
    }

    /// Open as a retained send would, waiting for the registry to publish the actor. The registry
    /// keeps a command sender while the test reads the empty session; a direct open would let the
    /// actor discard it as soon as the last sender is dropped.
    async fn open_for_retained_send(&self, key: &BindIdentity) {
        self.registry
            .actor_for_mode(key, Some(SECONDS), None, false, Some(StoreCreation::Send))
            .await
            .unwrap();
        assert!(self.registry.open_sessions().contains(key));
    }

    /// The folders of the session `key` in the ephemeral root.
    fn folders(&self, key: &BindIdentity) -> Vec<PathBuf> {
        ["heads", "logs", "objects"]
            .into_iter()
            .map(|folder| self.ephemeral().join(folder).join(addr(key).0))
            .collect()
    }
}

impl Drop for Rig {
    fn drop(&mut self) {
        if self.borrowed_root {
            return;
        }
        let _ = std::fs::remove_dir_all(&self.root);
    }
}

fn store_start(run: &str, retention: Option<u64>, ts: u64) -> Record {
    Record::RunStart(Box::new(RunStart {
        imported_ids: None,
        render_identity: None,
        model_follow: None,
        refuse_spend_limit: None,
        message_marks: None,
        named_speaker: None,
        kept_notice: None,
        run_id: run.into(),
        model: serde_json::from_value(
            serde_json::json!({"provider_module_id": "p", "model_id": "m"}),
        )
        .unwrap(),
        setup: Vec::new(),
        renderer_version: 1,
        submission_id: None,
        send_id: None,
        request_identity_digest: None,
        ts_ms: Some(ts),
        written_at_ms: Some(ts),
        session_class: None,
        retention_secs: retention,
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
        on_restart: None,
        seeded: None,
        refusal_schedule: None,
    }))
}

fn store_end(run: &str, ts: u64) -> Record {
    Record::RunEnd(RunEnd {
        run_id: run.into(),
        reason: RunFinishReason::Completed,
        usage: None,
        ts_ms: Some(ts),
        retries_used: 0,
        interrupt_reason: None,
        error: None,
    })
}

/// Gives `records`, those of a finished run, what its spend facts are built from, so that the
/// export can still take them. Without it the run owes facts that nothing can build.
fn exportable(records: &mut [Record]) {
    for record in records {
        match record {
            Record::RunStart(start) => {
                start.run_choices = Some(serde_json::json!({"config": {
                    "tools": [], "tool_choice": {"type": "auto"}, "generation": {},
                    "response_format": broca_protocol::request::ResponseFormat::default(),
                    "context_epoch": 0,
                }}));
            }
            Record::RunEnd(end) => end.usage = Some(Default::default()),
            _ => {}
        }
    }
}

/// The export holds run `run`'s spend.
fn store_billed(run: &str) -> Record {
    Record::Billed(broca_session_store::record::Billed { run_id: run.into() })
}

fn store_queued(retention: Option<u64>, ts: u64) -> Record {
    let receipt = Receipt {
        retention,
        ..Receipt::default()
    };
    Record::QueuedSend(QueuedSend {
        wait_for_account: None,
        replaces_send_id: None,
        refuse_spend_limit: None,
        media: Vec::new(),
        message_marks: None,
        named_speaker: None,
        kept_notice: None,
        submission_id: "queued".into(),
        send_id: None,
        input: Vec::new(),
        setup: Vec::new(),
        written_at_ms: Some(ts),
        ts_ms: Some(ts),
        request: None,
        receipt: Some(serde_json::to_value(receipt).unwrap().into()),
        delivery: None,
    })
}

fn store_steered(retention: Option<u64>, ts: u64) -> Record {
    let receipt = SteerReceipt {
        retention,
        ts_ms: Some(ts),
        ..SteerReceipt::default()
    };
    Record::Steer(broca_session_loop::queue::steer(Vec::new(), Some(ts), &receipt, None).unwrap())
}

fn store_paused(run: &str, ts: u64) -> Record {
    store_paused_for(run, ts, PauseReason::ToolHeld)
}

fn store_paused_for(run: &str, ts: u64, reason: PauseReason) -> Record {
    Record::Pause(Pause {
        run_id: run.into(),
        reason,
        ts_ms: Some(ts),
        error: None,
        account_limit: None,
        spend_limit: None,
        unsettled: None,
        routing_admission: None,
    })
}

fn seqs(records: Vec<Record>) -> Vec<(u64, Record)> {
    records
        .into_iter()
        .enumerate()
        .map(|(n, record)| (n as u64 + 1, record))
        .collect()
}

/// A pass leaves every session alone while the clock is far past the last one, and the same pass
/// deletes the expired session once the clock is believable.
#[tokio::test]
async fn a_pass_deletes_nothing_by_a_clock_that_jumped() {
    let rig = Rig::new("clock-jumped", Duration::from_secs(60)).await;
    let key = rig.key("expired");
    let records = [
        store_start("r1", Some(SECONDS), STARTED_MS),
        store_end("r1", ENDED_MS),
        store_billed("r1"),
    ];
    rig.seed(&key, &records, false).await;
    // The last pass was in 1970, so the clock is decades ahead of it.
    let saved = rig.ephemeral().join("retention-clock.json");
    std::fs::write(&saved, format!(r#"{{"believed_ms":{ENDED_MS}}}"#)).unwrap();
    let (mut since_full, mut startup) = (0, true);
    rig.registry
        .retention_pass(&rig.service, false, &mut since_full, &mut startup)
        .await;
    assert!(rig.holds(&key), "a clock that jumped deleted a session");
    assert_eq!((since_full, startup), (0, true), "the pass was skipped");

    std::fs::remove_file(&saved).unwrap();
    rig.registry
        .retention_pass(&rig.service, false, &mut since_full, &mut startup)
        .await;
    assert!(!rig.holds(&key), "a believed clock deletes the session");
}

#[tokio::test]
async fn exchange_cleanup_runs_off_the_pass_only_with_a_believed_clock_after_start() {
    let rig = Rig::new("exchange-cleanup", Duration::from_secs(60)).await;
    let mut time = rig.service.clock.now_ms();
    let saved = rig.ephemeral().join("retention-clock.json");
    // The test supplies two clock readings without changing real time or sleeping.
    std::fs::create_dir_all(rig.ephemeral()).unwrap();
    std::fs::write(&saved, r#"{"believed_ms":1000}"#).unwrap();
    let (observed, mut work) = tokio::sync::mpsc::unbounded_channel();
    rig.service
        .set_exchange_sweeper(move |at, _| observed.send(at).unwrap());
    let queue = |at, full, startup| {
        rig.service
            .sweep_exchanges_after_start(at, full, startup, rig.registry.stopping_signal())
    };
    assert!(queue(time, true, false).is_none(), "the clock jumped");
    time = 2_000;
    assert!(queue(time, true, true).is_none(), "startup full pass");
    assert!(queue(time, false, false).is_none(), "incremental pass");
    let work_task = queue(time, true, false).expect("hourly pass with believed time");
    work_task.await.unwrap();
    assert_eq!(work.try_recv().unwrap(), time);
    assert!(work.try_recv().is_err());
}

/// The first pass after an update finds no time saved by an earlier one. If the clock is two years
/// ahead just then, the kept deadlines the older version wrote are the only witness.
#[tokio::test]
async fn the_first_pass_after_an_update_deletes_nothing_by_a_clock_that_jumped() {
    let rig = Rig::new("clock-first", Duration::from_secs(60)).await;
    let key = rig.key("expired");
    let records = [
        store_start("r1", Some(SECONDS), STARTED_MS),
        store_end("r1", ENDED_MS),
        store_billed("r1"),
    ];
    rig.seed(&key, &records, false).await;
    let saved = rig.ephemeral().join("retention-clock.json");
    let kept = rig.ephemeral().join("retention-deadlines.json");
    std::fs::write(&kept, br#"{"format":1,"sessions":{}}"#).unwrap();
    let written = |ago: Duration| {
        std::fs::File::options()
            .write(true)
            .open(&kept)
            .unwrap()
            .set_modified(std::time::SystemTime::now() - ago)
            .unwrap();
    };
    written(Duration::from_secs(2 * 365 * 24 * 60 * 60));
    assert!(!saved.exists(), "nothing has saved a time yet");
    let (mut since_full, mut startup) = (0, true);
    rig.registry
        .retention_pass(&rig.service, false, &mut since_full, &mut startup)
        .await;
    assert!(rig.holds(&key), "a clock that jumped deleted a session");

    // With deadlines written an hour ago the same first pass deletes it.
    written(Duration::from_secs(60 * 60));
    std::fs::remove_file(&saved).unwrap();
    rig.registry
        .retention_pass(&rig.service, false, &mut since_full, &mut startup)
        .await;
    assert!(!rig.holds(&key), "a believed clock deletes the session");
}

/// A session's retention policy, last activity and deadline, as its run starts, queued sends,
/// steers, ends and pauses decide them.
#[test]
fn the_retention_rule_reads_a_session_history() {
    let start = store_start;
    let end = store_end;
    let queued = store_queued;
    let steered = store_steered;
    let paused = store_paused;
    let cases = vec![
        (
            "a finished run",
            vec![start("r1", Some(60), 1_000), end("r1", 2_000)],
            Some((60, 2_000, Some(62_000))),
        ),
        (
            "a send queued after it shortens the policy and is activity",
            vec![
                start("r1", Some(60), 1_000),
                end("r1", 2_000),
                queued(Some(30), 2_500),
            ],
            Some((30, 2_500, Some(32_500))),
        ),
        (
            "a steer into the running run shortens it",
            vec![
                start("r1", Some(60), 1_000),
                steered(Some(10), 1_500),
                end("r1", 2_000),
            ],
            Some((10, 2_000, Some(12_000))),
        ),
        (
            "a later send never lengthens a shortened one",
            vec![
                start("r1", Some(60), 1_000),
                queued(Some(30), 1_200),
                queued(Some(60), 1_400),
                end("r1", 2_000),
                start("r2", Some(60), 2_500),
                end("r2", 3_000),
            ],
            Some((30, 3_000, Some(33_000))),
        ),
        (
            "a later run that sets none keeps it",
            vec![
                start("r1", Some(60), 1_000),
                end("r1", 2_000),
                start("r2", None, 5_000),
                end("r2", 6_000),
            ],
            Some((60, 6_000, Some(66_000))),
        ),
        (
            "a running run has no deadline",
            vec![start("r1", Some(60), 1_000)],
            Some((60, 1_000, None)),
        ),
        (
            "a paused run has no deadline",
            vec![start("r1", Some(60), 1_000), paused("r1", 1_500)],
            Some((60, 1_500, None)),
        ),
        (
            "a first run that set none keeps the session forever",
            vec![start("r1", None, 1_000), end("r1", 2_000)],
            None,
        ),
        ("no run yet", vec![queued(Some(60), 1_000)], None),
    ];
    for (name, records, expected) in cases {
        assert_eq!(store_policy(&seqs(records)), expected, "{name}");
    }
}

/// An expired session in the ephemeral root is deleted by the sweep with everything it owns: its
/// head and kept head versions, its logs and objects, and a move's leftover stream. Its address
/// then reads as absent, and a later send there starts a new session.
#[tokio::test]
async fn an_expired_session_in_the_new_storage_is_deleted_with_everything_it_owns() {
    let rig = Rig::new("expired", Duration::from_secs(600)).await;
    let key = rig.key("expired");
    rig.seed(
        &key,
        &[
            store_start("r1", Some(SECONDS), STARTED_MS),
            store_end("r1", ENDED_MS),
            store_billed("r1"),
            Record::Moved(Moved {
                move_id: "store-move:1".into(),
                source_activity_ms: ENDED_MS,
                source_lineage: None,
            }),
        ],
        true,
    )
    .await;
    let owned = rig.folders(&key);
    for path in &owned {
        assert!(path.exists(), "{} before the sweep", path.display());
    }
    let stream = rig
        .root
        .join("session-store-moves/streams")
        .join(addr(&key).0);
    std::fs::create_dir_all(stream.parent().unwrap()).unwrap();
    std::fs::write(&stream, b"ciphertext stream fixture").unwrap();
    assert!(
        LocalBackend::new(rig.ephemeral())
            .head_versions(&addr(&key))
            .unwrap()
            .len()
            > 1,
        "the session keeps earlier head versions"
    );
    let settled = rig.runtime.settled_runs();
    let cache = &settled.media_indices;
    let address = addr(&key).0;
    let old = rig.runtime.current_view(&key).await.unwrap().unwrap();
    assert!(cache
        .get(
            &address,
            &old,
            "absent digest",
            &settled.media_generation(&address)
        )
        .await
        .unwrap()
        .is_none());
    assert_eq!(cache.full_builds(), 1);
    assert_eq!(cache.memory().entries, 1);
    drop(old);

    assert_eq!(rig.registry.sweep_once(DEADLINE_MS).await.unwrap(), 1);
    assert_eq!(
        cache.memory().entries,
        0,
        "deletion releases the media index"
    );
    assert!(!stream.exists());
    for path in &owned {
        assert!(!path.exists(), "{} is left", path.display());
    }
    assert!(rig.runtime.current_view(&key).await.unwrap().is_none());

    // A later send at the address starts a new session, with none of the deleted one's history.
    rig.open_for_retained_send(&key).await;
    assert!(rig.holds(&key));
    let view = rig.runtime.current_view(&key).await.unwrap().unwrap();
    assert!(view.operations.owner.first_start.is_none(), "a new session");
    assert!(cache
        .get(
            &address,
            &view,
            "absent digest",
            &settled.media_generation(&address)
        )
        .await
        .unwrap()
        .is_none());
    assert_eq!(cache.full_builds(), 2);
    assert!(rig.registry.stop_and_seal().await);
}

#[cfg(feature = "test-clock")]
async fn retained_read_fixture(
    name: &str,
    class: StorageClass,
) -> (Rig, BindIdentity, impl FnOnce(bool)) {
    use broca_session_store::expired::{self, Marker};
    use broca_session_store::record::{Retention, RetentionEvent};
    use cortexkit_role_llm_runner::session_retention::{Keep, RetentionPolicy};

    let rig = Rig::new(name, Duration::from_secs(600)).await;
    let key = rig.key("retained");
    rig.seed_in(
        class,
        &key,
        &[
            Record::Retention(Retention {
                event: RetentionEvent::Set,
                at_ms: STARTED_MS,
                policy: Some(
                    serde_json::to_value(RetentionPolicy::new(Keep::days(1), 0, true, false))
                        .unwrap(),
                ),
            }),
            store_start("r1", None, STARTED_MS),
            store_end("r1", ENDED_MS),
            store_billed("r1"),
        ],
        false,
    )
    .await;
    let addr = addr(&key);
    let root = class.store_root(&rig.root);
    let (stored, _) = LocalBackend::new(&root)
        .read_stored_head(&addr)
        .unwrap()
        .unwrap();
    let (head, _) = broca_session_store::head::open(&stored, &deployment()).unwrap();
    let heads = root.join("heads").join(&addr.0);
    let logs = root.join("logs").join(&addr.0);
    let ephemeral = rig.ephemeral();
    let triple = triple(&key);
    // Reproduce retention's marker, head rename and log removal in the same order. For the
    // control, leave the head in place: the marker alone does not prove that the session is gone.
    let cut = move |deleting| {
        expired::write(
            &ephemeral,
            &addr,
            &head.session_id,
            Marker {
                format: 1,
                triple,
                expired_at_ms: ENDED_MS + 86_400_000,
                seq: 0,
                next_tag: 1,
                next_notice_seq: 1,
                runs: vec!["r1".into()],
                history_version: Some(head.history_version),
                policy_deleted: Some(true),
                deleted_at_ms: None,
            },
            head.cipher(),
            &deployment(),
        )
        .unwrap();
        if deleting {
            std::fs::rename(heads.join("head"), heads.join("head.deleting")).unwrap();
        }
        std::fs::remove_dir_all(logs).unwrap();
    };
    (rig, key, cut)
}

#[cfg(feature = "test-clock")]
fn cut_after_head_reads(skip: usize, cut: impl FnOnce() + 'static) {
    broca_session_store::backend::after_next_head_read_for_test(move || {
        if skip == 0 {
            cut();
        } else {
            cut_after_head_reads(skip - 1, cut);
        }
    });
}

#[cfg(feature = "test-clock")]
async fn read_across_log_removal(
    deleting: bool,
) -> Result<crate::serve::SessionReadResponse, crate::serve::ServeError> {
    use crate::serve::{ServeHandler, SessionReadRequest};
    let name = if deleting {
        "read-deleting"
    } else {
        "read-live-io-error"
    };
    let (rig, key, cut) = retained_read_fixture(name, StorageClass::Durable).await;
    cut_after_head_reads(0, move || cut(deleting));
    rig.registry
        .read(SessionReadRequest::new(key, None, None))
        .await
}

#[cfg(feature = "test-clock")]
#[tokio::test]
async fn session_read_racing_committed_retention_deletion_is_unknown_session() {
    let read = read_across_log_removal(true).await;
    assert!(
        matches!(read, Err(crate::serve::ServeError::UnknownSession)),
        "{read:?}"
    );
}

#[cfg(feature = "test-clock")]
#[tokio::test]
async fn session_read_with_a_live_head_preserves_a_log_open_failure() {
    let read = read_across_log_removal(false).await;
    assert!(
        matches!(&read, Err(crate::serve::ServeError::Open(reason, None)) if reason == "broca could not read this session. Try again. If it keeps failing, broca's log has the cause."),
        "{read:?}"
    );
}

#[cfg(feature = "test-clock")]
#[tokio::test]
async fn session_head_racing_retention_deletion_is_unknown_session() {
    use crate::serve::{ServeError, ServeHandler};
    let (rig, key, cut) = retained_read_fixture("head-deleting", StorageClass::Durable).await;
    // Let the cheap position probe finish; cut the head read that loads the full view.
    cut_after_head_reads(1, move || cut(true));
    let reply = rig.registry.head(&key).await;
    assert!(
        matches!(reply, Err(ServeError::UnknownSession)),
        "{reply:?}"
    );
}

#[cfg(feature = "test-clock")]
fn fail_head_metadata_probe(head: PathBuf, code: i32, cut: impl FnOnce() + 'static) {
    use crate::store_open::next_head_probe_for_test;
    next_head_probe_for_test(head.clone(), move || {
        cut();
        next_head_probe_for_test(head, move || Err(std::io::Error::from_raw_os_error(code)));
        Err(std::io::Error::from_raw_os_error(code))
    });
}

#[cfg(feature = "test-clock")]
async fn swept_retention_seconds_session(name: &str) -> (Rig, BindIdentity, PathBuf) {
    let rig = Rig::new(name, Duration::from_secs(600)).await;
    let key = rig.key("expired");
    rig.seed(
        &key,
        &[
            store_start("r1", Some(SECONDS), STARTED_MS),
            store_end("r1", ENDED_MS),
            store_billed("r1"),
        ],
        false,
    )
    .await;
    assert_eq!(
        rig.registry.sweep_once(DEADLINE_MS + 1_000).await.unwrap(),
        1
    );
    assert_eq!(rig.runtime.class_of(&key).unwrap(), None);
    let head = broca_records::session_storage::session_storage_head(
        &rig.root,
        StorageClass::Ephemeral,
        &addr(&key).0,
    );
    (rig, key, head)
}

#[cfg(feature = "test-clock")]
fn fail_windows_head_lookup(head: PathBuf, code: i32) {
    crate::store_open::next_head_probe_for_test(head, move || {
        Err(std::io::Error::from_raw_os_error(code))
    });
}

#[cfg(feature = "test-clock")]
async fn released_retention_session(name: &str) -> (Rig, BindIdentity, PathBuf) {
    use crate::serve::ServeHandler;
    use cortexkit_role_llm_runner::session_retention::ReleaseState;

    let rig = Rig::new(name, Duration::from_secs(600)).await;
    let key = rig.key("released");
    rig.seed_in(
        StorageClass::Ordinary,
        &key,
        &[
            store_start("r1", None, STARTED_MS),
            store_end("r1", ENDED_MS),
            store_billed("r1"),
        ],
        false,
    )
    .await;
    let reply = rig
        .registry
        .session_release(&key, None, &Default::default(), None)
        .await
        .unwrap();
    assert_eq!(reply.state, ReleaseState::deleted());
    let clean_repeat = rig
        .registry
        .session_release(&key, None, &Default::default(), None)
        .await
        .unwrap();
    assert_eq!(clean_repeat.state, ReleaseState::absent());
    let head = broca_records::session_storage::session_storage_head(
        &rig.root,
        StorageClass::Ordinary,
        &addr(&key).0,
    );
    (rig, key, head)
}

#[cfg(feature = "test-clock")]
#[tokio::test]
async fn repeated_session_release_after_proven_deletion_answers_absent() {
    use crate::serve::ServeHandler;
    use cortexkit_role_llm_runner::session_retention::ReleaseState;

    let (rig, key, head) = released_retention_session("release-deleted-head-error").await;
    // Fail both metadata probes with Win32 ERROR_ACCESS_DENIED or ERROR_DELETE_PENDING.
    // The marker and directory listing still prove that there is no session to release.
    for code in [5, 303] {
        fail_head_metadata_probe(head.clone(), code, || {});
        let reply = rig
            .registry
            .session_release(&key, None, &Default::default(), None)
            .await;
        assert!(
            matches!(&reply, Ok(reply) if reply.state == ReleaseState::absent()),
            "{code}: {reply:?}"
        );
    }
}

#[cfg(feature = "test-clock")]
#[tokio::test]
async fn repeated_session_release_with_a_live_copy_preserves_open_failed() {
    use crate::serve::{ServeHandler, SessionChangeError};

    let (rig, key, head) = released_retention_session("release-live-head-error").await;
    // A prior release's marker does not prove that a new session at the address is gone.
    rig.seed_in(
        StorageClass::Ephemeral,
        &key,
        &[store_start("r2", None, ENDED_MS + 1_000)],
        false,
    )
    .await;
    fail_windows_head_lookup(head, 5);
    let reply = rig
        .registry
        .session_release(&key, None, &Default::default(), None)
        .await;
    assert!(
        matches!(&reply, Err(SessionChangeError::Transient(reason)) if reason == "open failed: broca could not locate this session. Try again."),
        "{reply:?}"
    );
}

#[cfg(feature = "test-clock")]
#[tokio::test]
async fn session_head_after_proven_seconds_deletion_answers_expired() {
    use crate::serve::{ServeError, ServeHandler};
    let (rig, key, head) = swept_retention_seconds_session("head-expired-lookup").await;

    // During deletion, Windows can refuse both the first lookup and the proof's recheck.
    for code in [5, 303] {
        fail_head_metadata_probe(head.clone(), code, || {});
        let reply = rig.registry.head(&key).await;
        assert!(
            matches!(
                reply,
                Err(ServeError::Expired {
                    expired_at_ms: DEADLINE_MS
                })
            ),
            "{code}: {reply:?}"
        );
    }
}

#[cfg(feature = "test-clock")]
#[tokio::test]
async fn session_head_admission_answers_expired_after_a_head_lookup_error() {
    use crate::serve::{ServeError, ServeHandler};
    let (rig, key, head) = swept_retention_seconds_session("head-expired-admission").await;
    for principal in [broca_protocol::BindPrincipal::Direct, flow_only_principal()] {
        let mut access = seconds_read_access(principal);
        access.op = "session.head".into();
        fail_head_metadata_probe(head.clone(), 303, || {});
        let reply = rig.registry.authorize_session_read(&key, &access).await;
        assert!(
            matches!(
                reply,
                Err(ServeError::Expired {
                    expired_at_ms: DEADLINE_MS
                })
            ),
            "{access:?}: {reply:?}"
        );
    }
}

#[cfg(feature = "test-clock")]
#[tokio::test]
async fn run_result_after_proven_seconds_deletion_answers_for_the_requested_run() {
    use crate::serve::{ServeError, ServeHandler};
    use broca_protocol::RunId;

    let (rig, key, head) = swept_retention_seconds_session("result-expired-lookup").await;
    fail_head_metadata_probe(head.clone(), 5, || {});
    let expired = rig.registry.run_result(&key, RunId("r1".into())).await;
    assert!(
        matches!(
            expired,
            Err(ServeError::Expired {
                expired_at_ms: DEADLINE_MS
            })
        ),
        "{expired:?}"
    );

    fail_head_metadata_probe(head, 303, || {});
    let unknown = rig
        .registry
        .run_result(&key, RunId("never-ran".into()))
        .await;
    assert!(
        matches!(&unknown, Err(ServeError::UnknownRun(id)) if id == "never-ran"),
        "{unknown:?}"
    );
}

#[cfg(feature = "test-clock")]
#[tokio::test]
async fn run_result_sender_admission_recognizes_proven_deletion_after_a_head_lookup_error() {
    use crate::serve::ServeHandler;

    let (rig, key, head) = swept_retention_seconds_session("result-expired-admission").await;
    fail_head_metadata_probe(head, 303, || {});
    let mut access = seconds_read_access(flow_only_principal());
    access.op = "run.result".into();
    rig.registry
        .authorize_session_read(&key, &access)
        .await
        .unwrap();
}

#[cfg(feature = "test-clock")]
#[tokio::test]
async fn session_read_after_proven_seconds_deletion_answers_expired() {
    use crate::serve::{ServeError, ServeHandler, SessionReadRequest};
    let (rig, key, head) = swept_retention_seconds_session("read-expired-head-error").await;

    // Windows can return ERROR_ACCESS_DENIED or ERROR_DELETE_PENDING probing the head.
    // Start both the preflight and the transcript read at that failure, after the sweep.
    for code in [5, 303] {
        fail_windows_head_lookup(head.clone(), code);
        let preflight = rig.registry.check_migration(&key, false).await;
        fail_windows_head_lookup(head.clone(), code);
        let read = rig
            .registry
            .read(SessionReadRequest::new(key.clone(), None, None))
            .await;
        assert!(
            preflight.is_ok()
                && matches!(
                    read,
                    Err(ServeError::Expired {
                        expired_at_ms: DEADLINE_MS
                    })
                ),
            "{code}: preflight={preflight:?}, read={read:?}"
        );
    }
}

#[cfg(feature = "test-clock")]
fn seconds_read_access(
    principal: broca_protocol::BindPrincipal,
) -> crate::reader_admission::ReadAccess {
    crate::reader_admission::ReadAccess {
        principal: Some(principal),
        op: "session.read".into(),
        send: None,
        run: None,
    }
}

#[cfg(feature = "test-clock")]
fn flow_only_principal() -> broca_protocol::BindPrincipal {
    broca_protocol::BindPrincipal::Reserved {
        module_id: broca_core::scope_admission::FLOW_ONLY_MODULE.into(),
    }
}

#[cfg(feature = "test-clock")]
#[tokio::test]
async fn session_read_admission_matches_clean_expiry_after_a_head_lookup_error() {
    use crate::serve::{ServeError, ServeHandler, SessionReadRequest};
    let (rig, key, head) = swept_retention_seconds_session("read-expired-admission").await;
    for principal in [broca_protocol::BindPrincipal::Direct, flow_only_principal()] {
        let access = seconds_read_access(principal);
        // Follow the same order as the wire handler, starting at reader admission.
        let read = || async {
            rig.registry.authorize_session_read(&key, &access).await?;
            rig.registry.check_migration(&key, false).await?;
            rig.registry
                .read(SessionReadRequest::new(key.clone(), None, None))
                .await
        };
        let normal = read().await.unwrap_err();
        assert!(matches!(
            normal,
            ServeError::Expired {
                expired_at_ms: DEADLINE_MS
            }
        ));

        // Refuse the initial metadata lookup and the second lookup used by the deletion proof.
        // The proof can still list the parent directory and confirm the address is absent.
        fail_head_metadata_probe(head.clone(), 303, || {});
        let injected = read().await.unwrap_err();
        assert!(
            matches!(
                (&normal, &injected),
                (
                    ServeError::Expired { expired_at_ms: clean },
                    ServeError::Expired { expired_at_ms: after_error },
                ) if clean == after_error
            ),
            "{access:?}: normal={normal:?}, injected={injected:?}"
        );
    }
}

#[cfg(feature = "test-clock")]
async fn assert_seconds_head_error_stays_open_failed(
    rig: &Rig,
    key: &BindIdentity,
    inject: impl Fn(),
) {
    use crate::serve::{ServeError, ServeHandler, SessionReadRequest};
    let unchanged = |error| {
        assert!(
            matches!(&error, ServeError::Open(reason, None) if reason == "broca could not locate this session. Try again."),
            "{error:?}"
        );
    };
    let principal = flow_only_principal();
    for op in ["session.read", "session.head", "run.result"] {
        let mut access = seconds_read_access(principal.clone());
        access.op = op.into();
        inject();
        unchanged(
            rig.registry
                .authorize_session_read(key, &access)
                .await
                .unwrap_err(),
        );
    }
    inject();
    unchanged(rig.registry.check_migration(key, false).await.unwrap_err());
    inject();
    unchanged(
        rig.registry
            .read(SessionReadRequest::new(key.clone(), None, None))
            .await
            .unwrap_err(),
    );
    inject();
    unchanged(rig.registry.head(key).await.unwrap_err());
    inject();
    unchanged(
        rig.registry
            .run_result(key, broca_protocol::RunId("r1".into()))
            .await
            .unwrap_err(),
    );
}

#[cfg(feature = "test-clock")]
#[tokio::test]
async fn session_read_with_seconds_marker_and_live_head_in_another_root_keeps_open_failed() {
    use crate::serve::{ServeError, ServeHandler};
    use broca_core::scope_admission::ScopeRefusal;
    use broca_protocol::BindPrincipal;

    let (rig, key, head) = swept_retention_seconds_session("read-expired-live-head").await;
    let Record::RunStart(mut start) = store_start("r2", None, DEADLINE_MS + 2_000) else {
        unreachable!("store_start builds a run start");
    };
    start.principal = Some(serde_json::to_value(BindPrincipal::Direct).unwrap());
    rig.seed_in(
        StorageClass::Durable,
        &key,
        &[
            Record::RunStart(start),
            store_end("r2", DEADLINE_MS + 3_000),
        ],
        false,
    )
    .await;
    let access = seconds_read_access(flow_only_principal());
    let admitted = rig.registry.authorize_session_read(&key, &access).await;
    assert!(
        matches!(
            admitted,
            Err(ServeError::ScopeRefused(ScopeRefusal::SenderNotOwner))
        ),
        "{admitted:?}"
    );
    assert_seconds_head_error_stays_open_failed(&rig, &key, || {
        fail_windows_head_lookup(head.clone(), 5);
    })
    .await;
}

#[cfg(feature = "test-clock")]
#[tokio::test]
async fn session_read_with_seconds_marker_and_inconclusive_head_probe_keeps_open_failed() {
    let (rig, key, head) = swept_retention_seconds_session("read-expired-uncheckable-head").await;
    // Neither directory listing can prove absence when the heads path cannot be listed.
    let heads = head.parent().unwrap().parent().unwrap();
    std::fs::remove_dir(heads).unwrap();
    std::fs::write(heads, b"not a directory").unwrap();
    assert_seconds_head_error_stays_open_failed(&rig, &key, || {
        fail_head_metadata_probe(head.clone(), 303, || {});
    })
    .await;
}

#[cfg(feature = "test-clock")]
#[tokio::test]
async fn session_head_rechecks_ambiguous_windows_metadata_errors() {
    use crate::serve::{ServeError, ServeHandler};

    // Win32 ERROR_ACCESS_DENIED and ERROR_DELETE_PENDING. Inject both even when the test
    // host's OS assigns those numbers a different meaning.
    for code in [5, 303] {
        for deleting in [true, false] {
            let (rig, key, cut) =
                retained_read_fixture("head-metadata", StorageClass::Durable).await;
            let head = broca_records::session_storage::session_storage_head(
                &rig.root,
                StorageClass::Durable,
                &addr(&key).0,
            );
            fail_head_metadata_probe(head, code, move || cut(deleting));
            let reply = rig.registry.head(&key).await;
            if deleting {
                assert!(
                    matches!(reply, Err(ServeError::UnknownSession)),
                    "{code}: {reply:?}"
                );
            } else {
                assert!(
                    matches!(&reply, Err(ServeError::Open(reason, None)) if reason == "broca could not locate this session. Try again."),
                    "{code}: {reply:?}"
                );
            }
        }
    }
}

#[cfg(feature = "test-clock")]
#[tokio::test]
async fn read_migration_preflight_defers_to_the_read_after_retention_deletion() {
    use crate::serve::{ServeError, ServeHandler};
    let (rig, key, cut) = retained_read_fixture("read-move-check", StorageClass::Durable).await;
    let head = broca_records::session_storage::session_storage_head(
        &rig.root,
        StorageClass::Durable,
        &addr(&key).0,
    );
    let folder = head.parent().unwrap().to_owned();
    fail_head_metadata_probe(head, 5, move || {
        cut(true);
        std::fs::remove_dir_all(folder).unwrap();
    });
    rig.registry.check_migration(&key, false).await.unwrap();
    assert!(matches!(
        rig.registry.head(&key).await,
        Err(ServeError::UnknownSession)
    ));
}

#[cfg(feature = "test-clock")]
#[tokio::test]
async fn session_reader_admission_racing_retention_deletion_is_unknown_session() {
    use crate::serve::{ServeError, ServeHandler};
    let (rig, key, cut) = retained_read_fixture("authorize-deleting", StorageClass::Durable).await;
    // Pass the authorization position probe so the subsequent view load sees the cut.
    cut_after_head_reads(1, move || cut(true));
    let access = crate::reader_admission::ReadAccess {
        op: "session.head".into(),
        ..Default::default()
    };
    let reply = rig.registry.authorize_session_read(&key, &access).await;
    assert!(
        matches!(reply, Err(ServeError::UnknownSession)),
        "{reply:?}"
    );
}

#[cfg(feature = "test-clock")]
#[tokio::test]
async fn run_status_racing_retention_deletion_is_unknown_session() {
    use crate::serve::{ServeError, ServeHandler};
    let (rig, key, cut) = retained_read_fixture("run-status-deleting", StorageClass::Durable).await;
    cut_after_head_reads(0, move || cut(true));
    let reply = rig
        .registry
        .run_status_reply(&key, broca_protocol::RunId("r1".into()))
        .await;
    assert!(
        matches!(reply, Err(ServeError::UnknownSession)),
        "{reply:?}"
    );
}

#[cfg(feature = "test-clock")]
#[tokio::test]
async fn run_status_response_racing_retention_deletion_is_unknown_session() {
    use crate::serve::{ServeError, ServeHandler};
    let (rig, key, cut) =
        retained_read_fixture("status-response-deleting", StorageClass::Durable).await;
    cut_after_head_reads(0, move || cut(true));
    let reply = rig
        .registry
        .run_status(&key, broca_protocol::RunId("r1".into()))
        .await;
    assert!(
        matches!(reply, Err(ServeError::UnknownSession)),
        "{reply:?}"
    );
}

#[cfg(feature = "test-clock")]
#[tokio::test]
async fn status_without_run_id_racing_retention_deletion_is_unknown_session() {
    use crate::serve::{ServeError, ServeHandler};
    let (rig, key, cut) = retained_read_fixture("status-deleting", StorageClass::Durable).await;
    cut_after_head_reads(0, move || cut(true));
    let reply = rig.registry.status(&key).await;
    assert!(
        matches!(reply, Err(ServeError::UnknownSession)),
        "{reply:?}"
    );
}

#[cfg(feature = "test-clock")]
#[tokio::test]
async fn send_status_racing_retention_deletion_is_unknown_session() {
    use crate::serve::{ServeError, ServeHandler};
    let (rig, key, cut) =
        retained_read_fixture("send-status-deleting", StorageClass::Durable).await;
    cut_after_head_reads(0, move || cut(true));
    let reply = rig.registry.send_status(&key, "send", None).await;
    assert!(
        matches!(reply, Err(ServeError::UnknownSession)),
        "{reply:?}"
    );
}

#[cfg(feature = "test-clock")]
#[tokio::test]
async fn session_subscribe_racing_retention_deletion_is_unknown_session() {
    use crate::serve::{ServeError, ServeHandler, SubscribeFrom};
    let (rig, key, cut) =
        retained_read_fixture("subscribe-deleting", StorageClass::Ephemeral).await;
    // Delete the session while the expiry check reads it, before attaching can take the session
    // lease.
    cut_after_head_reads(1, move || cut(true));
    let (sink, _deliveries) = tokio::sync::mpsc::channel(4);
    let reply = rig
        .registry
        .subscribe(&key, SubscribeFrom::Start, sink)
        .await;
    assert!(
        matches!(reply, Err(ServeError::UnknownSession)),
        "{reply:?}"
    );
}

#[cfg(feature = "test-clock")]
#[tokio::test]
async fn session_entries_racing_retention_deletion_is_not_held() {
    use crate::serve::ServeHandler;
    let (rig, key, cut) = retained_read_fixture("entries-deleting", StorageClass::Durable).await;
    cut_after_head_reads(0, move || cut(true));
    let reply = rig
        .registry
        .compaction_runner(
            &key,
            Some("ck-mc".into()),
            "session.entries".into(),
            serde_json::value::to_raw_value(&serde_json::json!({"select": {"by": "after"}}))
                .unwrap(),
        )
        .await;
    let error = serde_json::to_value(reply.unwrap_err()).unwrap();
    assert_eq!(error["code"], "compaction_not_permitted", "{error}");
    assert_eq!(error["detail"]["reason"], "session_not_held", "{error}");
}

/// An executor that notes, for each transport it is told to retire, whether the session's lease
/// was held at that moment.
struct RetiresTransports {
    leases: FileLeaseStore,
    /// One entry per retirement: true when it happened while the lease was held.
    under_lease: std::sync::Mutex<Vec<bool>>,
}

#[async_trait::async_trait]
impl RunExecutor for RetiresTransports {
    fn retire_session_transport(&self, session: &BindIdentity) {
        let held =
            broca_core::LeaseStore::acquire(&self.leases, &broca_core::lease_key_for(session))
                .is_err();
        self.under_lease.lock().unwrap().push(held);
    }
}

/// The sweep retires a deleted session's transport only while it holds that session's lease.
/// Once the lease is released a send can create a new session at the same address, and an
/// eviction then would close the new session's transport and stop its warming timer.
#[tokio::test]
async fn a_sweep_retires_a_deleted_sessions_transport_only_under_its_lease() {
    let root = Rig::folder("evicts-under-lease");
    let executor = Arc::new(RetiresTransports {
        leases: FileLeaseStore::new(root.join("leases")),
        under_lease: std::sync::Mutex::default(),
    });
    let rig = Rig::at(root, Duration::from_secs(600), executor.clone()).await;
    let key = rig.key("expired");
    rig.seed(
        &key,
        &[
            store_start("r1", Some(SECONDS), STARTED_MS),
            store_end("r1", ENDED_MS),
            store_billed("r1"),
        ],
        false,
    )
    .await;
    assert_eq!(rig.registry.sweep_once(DEADLINE_MS).await.unwrap(), 1);
    assert_eq!(*executor.under_lease.lock().unwrap(), vec![true]);
}

/// A deletion a crash cut short, after the session's head was marked deleted and before its logs
/// and objects went, leaves expired content on disk. The next sweep finds it and removes the
/// rest, with the move's cached stream; a session created at the address first removes it too.
#[tokio::test]
async fn a_deletion_a_crash_cut_short_is_finished_by_the_next_sweep_or_a_new_session() {
    for finished_by_sweep in [true, false] {
        let rig = Rig::new("cut-short", Duration::from_secs(600)).await;
        let key = rig.key("cut-short");
        rig.seed(
            &key,
            &[
                store_start("r1", Some(SECONDS), STARTED_MS),
                store_end("r1", ENDED_MS),
                store_billed("r1"),
            ],
            true,
        )
        .await;
        let owned = rig.folders(&key);
        let stream = rig
            .root
            .join("session-store-moves/streams")
            .join(addr(&key).0);
        std::fs::create_dir_all(stream.parent().unwrap()).unwrap();
        std::fs::write(&stream, b"ciphertext stream fixture").unwrap();
        // Where a crash right after the head's deletion mark leaves a session.
        let heads = rig.ephemeral().join("heads").join(addr(&key).0);
        std::fs::rename(heads.join("head"), heads.join("head.deleting")).unwrap();
        let log = rig.ephemeral().join("logs").join(addr(&key).0);
        assert!(log.exists(), "the deleted session's logs are still on disk");

        if finished_by_sweep {
            assert_eq!(rig.registry.sweep_once(DEADLINE_MS).await.unwrap(), 0);
            assert!(!stream.exists(), "the cached stream is left");
            for path in &owned {
                assert!(!path.exists(), "{} is left", path.display());
            }
        } else {
            rig.open_for_retained_send(&key).await;
            assert!(
                !heads.join("head.deleting").exists(),
                "the deletion mark is left"
            );
            let view = rig.runtime.current_view(&key).await.unwrap().unwrap();
            assert!(view.operations.owner.first_start.is_none(), "a new session");
            assert!(rig.registry.stop_and_seal().await);
        }
    }
}

/// A deletion a crash cut short in the durable root is finished by the next pass too. No pass
/// lists that root's sessions, so the session's mark is what finds it: the mark stays until the
/// rest of the session is gone, and goes with it.
#[tokio::test]
async fn a_deletion_a_crash_cut_short_outside_the_ephemeral_root_is_finished() {
    let rig = Rig::new("cut-short-durable", Duration::from_secs(600)).await;
    let key = rig.key("cut-short-durable");
    rig.seed_in(
        StorageClass::Durable,
        &key,
        &[
            store_start("r1", None, STARTED_MS),
            store_end("r1", ENDED_MS),
            store_billed("r1"),
        ],
        true,
    )
    .await;
    let root = StorageClass::Durable.store_root(&rig.root);
    super::marks::mark(&root, &addr(&key)).unwrap();
    // Where a crash right after the head's deletion mark leaves a session.
    let heads = root.join("heads").join(addr(&key).0);
    std::fs::rename(heads.join("head"), heads.join("head.deleting")).unwrap();
    let owned: Vec<PathBuf> = ["heads", "logs", "objects"]
        .into_iter()
        .map(|folder| root.join(folder).join(addr(&key).0))
        .collect();
    assert!(
        owned[1].exists(),
        "the deleted session's logs are still on disk"
    );

    assert!(rig
        .service
        .sweep_store(&rig.runtime, DEADLINE_MS, false)
        .await
        .is_empty());
    for path in &owned {
        assert!(!path.exists(), "{} is left", path.display());
    }
    assert!(
        !root.join("retained").join(addr(&key).0).exists(),
        "the mark outlived the session"
    );
}

/// A pass leaves the mark of a session in the durable root alone while a writer holds the
/// session's lease, even when the session as stored needs none: the writer marks the session
/// before the batch that gives it a deadline, so the pass may be reading it from before that
/// batch. Once that batch lands, the mark finds the session when it comes due.
#[tokio::test]
async fn a_pass_keeps_the_mark_of_a_session_a_writer_holds() {
    use broca_session_store::record::{Retention, RetentionEvent};
    use cortexkit_role_llm_runner::session_retention::{Keep, RetentionPolicy};
    let rig = Rig::new("mark-held", Duration::from_secs(600)).await;
    let key = rig.key("mark-held");
    rig.seed_in(
        StorageClass::Durable,
        &key,
        &[
            store_start("r1", None, STARTED_MS),
            store_end("r1", ENDED_MS),
            store_billed("r1"),
        ],
        false,
    )
    .await;
    let root = StorageClass::Durable.store_root(&rig.root);
    let mark = root.join("retained").join(addr(&key).0);
    let leases = FileLeaseStore::new(rig.root.join("leases"));
    let lease = broca_core::LeaseStore::acquire(&leases, &broca_core::lease_key_for(&key)).unwrap();
    // The writer marks the session, then a pass runs before its batch.
    super::marks::mark(&root, &addr(&key)).unwrap();
    assert!(rig
        .service
        .sweep_store(&rig.runtime, DEADLINE_MS, false)
        .await
        .is_empty());
    assert!(
        mark.exists(),
        "the pass removed the mark of a session a writer holds"
    );

    let mut writer = Session::load(
        LocalBackend::new(&root),
        addr(&key),
        &triple(&key),
        &deployment(),
    )
    .await
    .unwrap();
    let policy = RetentionPolicy::new(Keep::days(1), 0, true, false);
    writer
        .append(
            &[Record::Retention(Retention {
                event: RetentionEvent::Set,
                at_ms: ENDED_MS,
                policy: Some(serde_json::to_value(policy).unwrap()),
            })],
            true,
        )
        .await
        .unwrap();
    writer.close().await.unwrap();
    drop(lease);

    let due = ENDED_MS + 2 * 24 * 60 * 60 * 1_000;
    assert_eq!(
        rig.service.sweep_store(&rig.runtime, due, false).await,
        vec![key.clone()],
        "the session came due unmarked"
    );
    assert!(!mark.exists());
}

/// The files with the whole text of a session's cut tool results go with the session, and a full
/// pass removes those that are too old.
#[tokio::test]
async fn saved_tool_outputs_go_with_their_session_and_after_seven_days() {
    use cortexkit_role_llm_runner::saved_output::{file_name, folder, KEEP};
    let rig = Rig::new("outputs", Duration::from_secs(600)).await;
    let data = rig.root.join("data");
    let outputs = broca_core::saved_output::OutputFolder::new(&data).unwrap();
    rig.service.set_output_folder(outputs);
    let (gone, kept) = (rig.key("gone"), rig.key("kept"));
    let start = |retention| store_start("r1", retention, STARTED_MS);
    let ended = [store_end("r1", ENDED_MS), store_billed("r1")];
    let records = |retention| [&[start(retention)], &ended[..]].concat();
    rig.seed(&gone, &records(Some(SECONDS)), false).await;
    rig.seed(&kept, &records(None), false).await;
    let saved = |key: &BindIdentity| {
        let folder = folder(&data, "broca", "runner", &key.session).unwrap();
        std::fs::create_dir_all(&folder).unwrap();
        let file = folder.join(file_name("call"));
        std::fs::write(&file, "the whole text").unwrap();
        file
    };
    let (of_gone, of_kept) = (saved(&gone), saved(&kept));

    assert_eq!(rig.registry.sweep_once(DEADLINE_MS).await.unwrap(), 1);
    assert!(!rig.holds(&gone) && !of_gone.exists());
    assert!(rig.holds(&kept) && of_kept.exists());

    let now = broca_core::clock::epoch_millis().unwrap();
    let seven_days = u64::try_from(KEEP.as_millis()).unwrap();
    rig.registry
        .sweep_once(now + seven_days - 60_000)
        .await
        .unwrap();
    assert!(of_kept.exists());
    rig.registry
        .sweep_once(now + seven_days + 60_000)
        .await
        .unwrap();
    assert!(!of_kept.exists() && rig.holds(&kept));
}

/// A session whose policy hasn't expired is kept until its deadline; one whose lease is held is
/// kept by the sweep past it, and so is one whose run's spend isn't exported yet, since only
/// the session records it; one with a run still going, or whose first run set no retention,
/// has no deadline at all. Only the expired session nobody uses is deleted.
#[tokio::test]
async fn unexpired_and_leased_sessions_in_the_new_storage_are_kept() {
    let rig = Rig::new("kept", Duration::from_secs(600)).await;
    let finished = [
        store_start("r1", Some(SECONDS), STARTED_MS),
        store_end("r1", ENDED_MS),
        store_billed("r1"),
    ];
    let idle = rig.key("idle");
    let open = rig.key("open");
    let owed = rig.key("owed");
    let running = rig.key("running");
    let forever = rig.key("forever");
    rig.seed(&idle, &finished, false).await;
    rig.seed(&open, &finished, false).await;
    let mut unexported = finished[..2].to_vec();
    exportable(&mut unexported);
    rig.seed(&owed, &unexported, false).await;
    rig.seed(
        &running,
        &[store_start("r1", Some(SECONDS), STARTED_MS)],
        false,
    )
    .await;
    rig.seed(
        &forever,
        &[
            store_start("r1", None, STARTED_MS),
            store_end("r1", ENDED_MS),
        ],
        false,
    )
    .await;
    let leases = FileLeaseStore::new(rig.root.join("leases"));
    let _lease =
        broca_core::LeaseStore::acquire(&leases, &broca_core::lease_key_for(&open)).unwrap();

    assert_eq!(rig.registry.sweep_once(DEADLINE_MS - 1).await.unwrap(), 0);
    for key in [&idle, &open, &owed, &running, &forever] {
        assert!(rig.holds(key), "{} before its deadline", key.session);
    }

    assert_eq!(rig.registry.sweep_once(DEADLINE_MS).await.unwrap(), 1);
    assert!(!rig.holds(&idle), "the expired session nobody uses");
    for key in [&open, &owed, &running, &forever] {
        assert!(rig.holds(key), "{} at the deadline", key.session);
    }
    assert_eq!(
        rig.registry.sweep_once(DEADLINE_MS * 1_000).await.unwrap(),
        0
    );
    for key in [&open, &owed, &running, &forever] {
        assert!(rig.holds(key), "{} long after", key.session);
    }
}

/// The deadlines a pass found are kept on disk, so the first pass after a restart reads only the
/// sessions that changed since. Here the session's open log is damaged in place after the first
/// pass, keeping its length, so its position doesn't move: a pass that read it again would
/// count it unreadable.
#[tokio::test]
async fn a_restarted_pass_reads_no_session_the_kept_deadlines_already_decide() {
    let rig = Rig::new("kept-deadlines", Duration::from_secs(600)).await;
    let key = rig.key("idle");
    rig.seed(
        &key,
        &[
            store_start("r1", Some(SECONDS), STARTED_MS),
            store_end("r1", ENDED_MS),
            store_billed("r1"),
        ],
        false,
    )
    .await;
    assert!(rig
        .service
        .sweep_store(&rig.runtime, DEADLINE_MS - 1, false)
        .await
        .is_empty());
    assert_eq!(rig.service.unreadable_sessions(), 0);

    let logs = rig.ephemeral().join("logs").join(addr(&key).0);
    let log = std::fs::read_dir(&logs)
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .path();
    let mut bytes = std::fs::read(&log).unwrap();
    let last = bytes.len() - 20;
    bytes[last] ^= 0xff;
    std::fs::write(&log, &bytes).unwrap();

    let leases = Arc::new(FileLeaseStore::new(rig.root.join("leases")));
    let restarted = RetentionService::new(&rig.root, leases).unwrap();
    assert!(restarted
        .sweep_store(&rig.runtime, DEADLINE_MS - 1, false)
        .await
        .is_empty());
    assert_eq!(
        restarted.unreadable_sessions(),
        0,
        "the restarted pass read a session whose kept deadline already decided it"
    );
    assert!(rig.holds(&key));
}

/// Opening a closed session decides its expiry from the deadline a pass kept for its current
/// head, without loading the session: the open reads it anyway once its actor starts. Before any
/// pass, nothing is kept and the session's ledger tells it; once the deadline has come, the
/// session is loaded to confirm before anything acts on it.
#[tokio::test]
async fn an_open_decides_expiry_from_the_kept_deadline_without_loading_the_session() {
    let rig = Rig::new("open-kept-deadline", Duration::from_secs(600)).await;
    let key = rig.key("idle");
    rig.seed(
        &key,
        &[
            store_start("r1", Some(SECONDS), STARTED_MS),
            store_end("r1", ENDED_MS),
            store_billed("r1"),
        ],
        false,
    )
    .await;
    let expiry_loads = || {
        rig.runtime
            .views()
            .memory(|_| 0)
            .loads_by_reason
            .unwrap_or_default()
            .get("expiry")
            .map_or(0, |loads| loads.loads)
    };
    let check = || {
        rig.runtime
            .expiry_with_view(&key, None, DEADLINE_MS - 1, false, Some(&rig.service), None)
    };
    // No pass has run: nothing is known, so the session's ledger is read to tell.
    let (expired, view) = check().await.unwrap();
    assert_eq!((expired, view.is_some()), (None, false));
    assert_eq!(expiry_loads(), 0);

    assert!(rig
        .service
        .sweep_store(&rig.runtime, DEADLINE_MS - 1, false)
        .await
        .is_empty());
    let (expired, view) = check().await.unwrap();
    assert_eq!(
        (expired, view.is_some()),
        (None, false),
        "the kept deadline decided it, without the session's records"
    );
    assert_eq!(expiry_loads(), 0);

    // Once the deadline has come, the session is loaded to confirm it before anything acts.
    let (expired, _) = rig
        .runtime
        .expiry_with_view(&key, None, DEADLINE_MS, false, Some(&rig.service), None)
        .await
        .unwrap();
    assert_eq!(expired, Some(DEADLINE_MS));
    assert_eq!(expiry_loads(), 1);
}

/// A pass decides a session whose head file hasn't changed since the last pass from its kept
/// deadline, without opening the head: a full pass goes over every session in the ephemeral
/// root. Once that deadline has passed, the session is read and deleted as before.
#[tokio::test]
async fn a_later_pass_reads_no_head_that_has_not_changed() {
    let rig = Rig::new("unchanged-heads", Duration::from_secs(600)).await;
    let key = rig.key("idle");
    rig.seed(
        &key,
        &[
            store_start("r1", Some(SECONDS), STARTED_MS),
            store_end("r1", ENDED_MS),
            store_billed("r1"),
        ],
        false,
    )
    .await;
    assert!(rig
        .service
        .sweep_store(&rig.runtime, DEADLINE_MS - 1, false)
        .await
        .is_empty());

    let before = broca_session_store::backend::head_file_reads();
    assert!(rig
        .service
        .sweep_store(&rig.runtime, DEADLINE_MS - 1, false)
        .await
        .is_empty());
    assert_eq!(
        broca_session_store::backend::head_file_reads(),
        before,
        "the second pass read a head that hadn't changed"
    );

    assert_eq!(
        rig.service
            .sweep_store(&rig.runtime, DEADLINE_MS, false)
            .await,
        vec![key.clone()],
        "a kept deadline that has passed still deletes the session"
    );
    assert!(!rig.holds(&key));
}

/// A pass between full passes reads only the sessions whose kept deadline has come. It lists no
/// folder, so a session seeded after the last full pass waits for the next one even once it has
/// expired, while a kept session whose deadline has come is deleted at once.
#[tokio::test]
async fn a_pass_between_full_passes_deletes_only_sessions_whose_kept_deadline_came() {
    let rig = Rig::new("due-passes", Duration::from_secs(600)).await;
    let records = || {
        [
            store_start("r1", Some(SECONDS), STARTED_MS),
            store_end("r1", ENDED_MS),
            store_billed("r1"),
        ]
    };
    let kept = rig.key("kept");
    rig.seed(&kept, &records(), false).await;
    assert!(rig
        .service
        .sweep_store(&rig.runtime, DEADLINE_MS - 1, false)
        .await
        .is_empty());
    let unlisted = rig.key("unlisted");
    rig.seed(&unlisted, &records(), false).await;

    assert!(rig
        .service
        .sweep_due_store(&rig.runtime, DEADLINE_MS - 1)
        .await
        .is_empty());
    assert_eq!(
        rig.service.sweep_due_store(&rig.runtime, DEADLINE_MS).await,
        vec![kept.clone()]
    );
    assert!(!rig.holds(&kept));
    assert!(
        rig.holds(&unlisted),
        "a pass between full passes found a session no full pass had listed"
    );
    assert_eq!(
        rig.service
            .sweep_store(&rig.runtime, DEADLINE_MS, false)
            .await,
        vec![unlisted.clone()]
    );
    assert!(!rig.holds(&unlisted));
}

/// The file a person attached is staged unencrypted beside the sessions, and is deleted once its
/// time is up, without waiting for somebody to attach another.
#[tokio::test]
async fn retention_pass_removes_expired_uploads() {
    use cortexkit_role_llm_runner::attachments::UploadBeginRequest;
    use sha2::{Digest, Sha256};
    let rig = Rig::new("upload-expiry", Duration::from_secs(600)).await;
    // A root nothing was uploaded under has nothing to remove.
    rig.registry.sweep_once(0).await.unwrap();
    broca_core::media_uploads::create_upload_directories(&rig.root).unwrap();
    let uploads = broca_core::media_uploads::Uploads::at(&rig.root);
    let session = broca_protocol::BindIdentity::new("", "runner", "uploads");
    let now = broca_core::clock::epoch_millis().unwrap() / 1000;
    let bytes = b"a private photo";
    let upload = |at: u64| {
        let request = UploadBeginRequest::new(
            "image/png",
            bytes.len() as u64,
            format!("{:x}", Sha256::digest(bytes)),
        );
        let id = uploads.begin(&session, &request, at).unwrap().upload_id;
        uploads.append(&session, &id, 0, bytes, at).unwrap();
        uploads.commit(&session, &id, at).unwrap();
        ["objects", "refs"].map(|folder| rig.root.join("media-uploads").join(folder).join(&id))
    };
    // Begun first: beginning an upload removes the expired ones itself.
    let fresh = upload(now);
    let old = upload(now - 2 * 60 * 60);
    assert!(old.iter().chain(&fresh).all(|path| path.exists()));
    rig.registry.sweep_once(0).await.unwrap();
    assert!(old.iter().all(|path| !path.exists()), "{old:?}");
    assert!(fresh.iter().all(|path| path.exists()), "{fresh:?}");
}

#[tokio::test]
async fn retention_pass_expires_old_request_dumps() {
    let rig = Rig::new("request-dump-expiry", Duration::from_secs(600)).await;
    let root = rig.root.join(crate::store_request_dump::DUMP_FOLDER);
    let empty_session = root.join("empty-session");
    let mixed_session = root.join("mixed-session");
    let old_run = empty_session.join("old-run");
    let mixed_old = mixed_session.join("old-run");
    let fresh_run = mixed_session.join("fresh-run");
    for run in [&old_run, &mixed_old, &fresh_run] {
        std::fs::create_dir_all(run).unwrap();
        std::fs::write(run.join("s1.json"), b"body").unwrap();
    }
    let old_file = root.join("old.json");
    let fresh_file = root.join("fresh.json");
    std::fs::write(&old_file, b"old").unwrap();
    std::fs::write(&fresh_file, b"fresh").unwrap();
    #[cfg(unix)]
    {
        let outside = rig.root.join("outside");
        std::fs::create_dir_all(&outside).unwrap();
        std::fs::write(outside.join("keep"), b"keep").unwrap();
        std::os::unix::fs::symlink(&outside, root.join("linked-session")).unwrap();
        std::os::unix::fs::symlink(&outside, mixed_session.join("linked-run")).unwrap();
        std::os::unix::fs::symlink(&outside, old_run.join("linked-outside")).unwrap();
        std::os::unix::fs::symlink(outside.join("keep"), root.join("linked-file")).unwrap();
    }
    let old = std::time::SystemTime::now() - Duration::from_secs(25 * 60 * 60);
    for path in [&old_run, &mixed_old] {
        crate::store_request_dump::set_directory_modified(path, old).unwrap();
    }
    // Windows needs write access to change a file's times; a read-only handle is refused.
    std::fs::OpenOptions::new()
        .write(true)
        .open(&old_file)
        .unwrap()
        .set_modified(old)
        .unwrap();
    rig.registry.sweep_once(0).await.unwrap();
    assert!(!old_run.exists());
    assert!(!empty_session.exists());
    assert!(!mixed_old.exists());
    assert!(mixed_session.exists());
    assert!(fresh_run.join("s1.json").exists());
    assert!(!old_file.exists());
    assert!(fresh_file.exists());
    #[cfg(unix)]
    {
        assert!(rig.root.join("outside/keep").exists());
        assert!(root.join("linked-file").is_symlink());
        assert!(root.join("linked-session").is_symlink());
        assert!(mixed_session.join("linked-run").is_symlink());
    }
}

/// The first pass is full, then one in every `FULL_PASS_EVERY`, and a pass the clock's change
/// started is full and counts as the latest.
#[test]
fn full_passes_come_first_then_every_full_pass_every_passes() {
    use crate::retention::{next_pass, FULL_PASS_EVERY};
    let mut since_full = 0;
    let mut fulls = Vec::new();
    for pass in 0..(2 * FULL_PASS_EVERY + 1) {
        let full;
        (full, since_full) = next_pass(since_full, false);
        if full {
            fulls.push(pass);
        }
    }
    assert_eq!(fulls, vec![0, FULL_PASS_EVERY, 2 * FULL_PASS_EVERY]);
    let (full, since_full) = next_pass(5, true);
    assert!(full);
    let mut cheap = 0;
    let mut since = since_full;
    loop {
        let full;
        (full, since) = next_pass(since, false);
        if full {
            break;
        }
        cheap += 1;
    }
    assert_eq!(cheap, FULL_PASS_EVERY - 1);
}

/// A fork's session in the ephemeral root, which holds only its fork's records, is kept until
/// its retention time past the fork's idle time after its newest record, and then deleted by the
/// same sweep, with no deletion deferred for want of a reading.
#[tokio::test]
async fn a_forks_session_is_deleted_once_its_records_say_it_may_be() {
    use broca_session_store::record::{Fork, ForkEvent};
    let rig = Rig::new("fork", Duration::from_secs(600)).await;
    let key = rig.key("head:fork:fork-1");
    let fact = |event, at_ms| Fork {
        fork_id: "fork-1".into(),
        event,
        at_ms,
        ask_id: None,
        attempt: None,
        question: None,
        answer: None,
        finish: None,
        usage: None,
        principal: None,
        base: None,
        admission_id: None,
        idle_ms: None,
        retain_ms: None,
        detail: None,
        effort: None,
        effort_applied: None,
    };
    const IDLE_MS: u64 = 600_000;
    const RETAIN_MS: u64 = 3_600_000;
    rig.seed(
        &key,
        &[
            Record::Fork(Fork {
                principal: Some("colliculus".into()),
                base: Some(serde_json::json!({"run_id": "r1"})),
                idle_ms: Some(IDLE_MS),
                retain_ms: Some(RETAIN_MS),
                ..fact(ForkEvent::Prepared, STARTED_MS)
            }),
            Record::Fork(fact(ForkEvent::Ended, ENDED_MS)),
        ],
        false,
    )
    .await;
    let deadline = ENDED_MS + IDLE_MS + RETAIN_MS;
    let records = LocalBackend::new(rig.ephemeral());
    let position = Session::stored_position(&records, &addr(&key), &deployment())
        .await
        .unwrap()
        .unwrap();
    let view = Session::view_at(
        &records,
        addr(&key),
        &triple(&key),
        &deployment(),
        &position,
    )
    .await
    .unwrap();
    assert_eq!(
        store_policy(&view.records_from(0).await.unwrap()),
        Some((RETAIN_MS / 1_000, ENDED_MS, Some(deadline)))
    );
    drop(view);

    assert_eq!(rig.registry.sweep_once(deadline - 1).await.unwrap(), 0);
    assert!(
        rig.holds(&key),
        "the fork's answers are kept until its deadline"
    );
    assert_eq!(rig.registry.sweep_once(deadline).await.unwrap(), 1);
    assert!(
        !rig.holds(&key),
        "the fork's session is deleted at its deadline"
    );
    for path in rig.folders(&key) {
        assert!(!path.exists(), "{} is left", path.display());
    }
}

/// The operator deletes a session in either storage class that holds no work, however it was
/// kept: its head, logs and objects go, and its expiry marker stays, so reads of its runs answer
/// expired. A session with a run going or paused, a queued send or spend still to export is
/// refused by what it holds;
/// one an actor holds open, by its lease; and an address with no session has nothing to delete.
#[tokio::test]
async fn the_operator_deletes_a_session_that_holds_no_work() {
    use crate::retention::store::OperatorDeletion;
    let rig = Rig::new("operator", Duration::from_secs(600)).await;
    let billed = || {
        Record::Billed(broca_session_store::record::Billed {
            run_id: "r1".into(),
        })
    };
    let finished = [
        store_start("r1", None, STARTED_MS),
        store_end("r1", ENDED_MS),
        billed(),
    ];
    let durable = rig.key("durable");
    let owed = rig.key("owed");
    let ephemeral = rig.key("ephemeral");
    let running = rig.key("running");
    let paused = rig.key("paused");
    let signed_out = rig.key("signed-out");
    let queued = rig.key("queued");
    let open = rig.key("open");
    rig.seed_in(StorageClass::Durable, &durable, &finished, true)
        .await;
    rig.seed(&ephemeral, &finished, false).await;
    rig.seed_in(
        StorageClass::Durable,
        &running,
        &[store_start("r1", None, STARTED_MS)],
        false,
    )
    .await;
    rig.seed_in(
        StorageClass::Durable,
        &paused,
        &[
            store_start("r1", None, STARTED_MS),
            store_paused("r1", ENDED_MS),
        ],
        false,
    )
    .await;
    rig.seed_in(
        StorageClass::Durable,
        &signed_out,
        &[
            store_start("r1", None, STARTED_MS),
            store_paused_for("r1", ENDED_MS, PauseReason::AuthRequired),
        ],
        false,
    )
    .await;
    rig.seed_in(
        StorageClass::Durable,
        &queued,
        &[
            store_start("r1", None, STARTED_MS),
            store_end("r1", ENDED_MS),
            billed(),
            store_queued(None, ENDED_MS),
        ],
        false,
    )
    .await;
    let mut unexported = finished[..2].to_vec();
    exportable(&mut unexported);
    rig.seed_in(StorageClass::Durable, &owed, &unexported, false)
        .await;
    rig.seed_in(StorageClass::Durable, &open, &finished, false)
        .await;
    let leases = FileLeaseStore::new(rig.root.join("leases"));
    let _lease =
        broca_core::LeaseStore::acquire(&leases, &broca_core::lease_key_for(&open)).unwrap();
    let delete_with = |key: BindIdentity, paused_run: bool| {
        let (service, runtime) = (rig.service.clone(), rig.runtime.clone());
        async move {
            service
                .delete_store_session_for_operator(&runtime, &key, DEADLINE_MS, paused_run)
                .await
                .unwrap()
        }
    };
    let delete = |key: BindIdentity| delete_with(key, false);
    let durable_folders: Vec<PathBuf> = ["heads", "logs", "objects"]
        .into_iter()
        .map(|folder| {
            StorageClass::Durable
                .store_root(&rig.root)
                .join(folder)
                .join(addr(&durable).0)
        })
        .collect();
    for path in &durable_folders {
        assert!(path.exists(), "{} before the deletion", path.display());
    }

    for key in [&durable, &ephemeral] {
        assert_eq!(
            delete(key.clone()).await,
            OperatorDeletion::Deleted,
            "{}",
            key.session
        );
        assert!(
            rig.runtime.class_of(key).unwrap().is_none(),
            "{}",
            key.session
        );
        assert!(rig.runtime.current_view(key).await.unwrap().is_none());
        assert_eq!(
            rig.runtime
                .expired_at(key, Some("r1"), DEADLINE_MS)
                .await
                .unwrap(),
            Some(DEADLINE_MS),
            "a read of the deleted run answers expired"
        );
        assert_eq!(delete(key.clone()).await, OperatorDeletion::Absent);
    }
    for path in &durable_folders {
        assert!(!path.exists(), "{} is left", path.display());
    }
    assert_eq!(
        delete(running.clone()).await,
        OperatorDeletion::Busy("a run is active or paused")
    );
    assert_eq!(
        delete(paused.clone()).await,
        OperatorDeletion::Busy("a run is active or paused")
    );
    assert_eq!(
        delete(signed_out.clone()).await,
        OperatorDeletion::Busy("a run is active or paused")
    );
    // Asked to delete a paused run, the operator deletion still keeps a running run and one
    // waiting on calls a provider holds: broca owes that provider a `tool.withdraw` for each
    // call, which deleting the session would lose.
    assert_eq!(
        delete_with(running.clone(), true).await,
        OperatorDeletion::Busy("a run is active or paused")
    );
    assert_eq!(
        delete_with(paused.clone(), true).await,
        OperatorDeletion::Busy("a run is active or paused")
    );
    assert_eq!(
        delete_with(signed_out.clone(), true).await,
        OperatorDeletion::Deleted
    );
    assert!(rig.runtime.class_of(&signed_out).unwrap().is_none());
    assert_eq!(
        rig.runtime
            .expired_at(&signed_out, Some("r1"), DEADLINE_MS)
            .await
            .unwrap(),
        Some(DEADLINE_MS),
        "a read of the deleted paused run answers expired"
    );
    assert_eq!(
        delete(queued.clone()).await,
        OperatorDeletion::Busy("sends are queued")
    );
    assert_eq!(
        delete(owed.clone()).await,
        OperatorDeletion::Busy("a run's spend is not exported yet")
    );
    assert_eq!(delete(open.clone()).await, OperatorDeletion::Held);
    for key in [&running, &paused, &queued, &owed, &open] {
        assert!(
            rig.runtime.class_of(key).unwrap().is_some(),
            "{} is kept",
            key.session
        );
    }
    assert_eq!(delete(rig.key("never")).await, OperatorDeletion::Absent);
}

/// Records what a deletion asked it to withdraw, and whether the session was still there then.
struct SeenWithdrawals {
    runtime: Arc<StoreRuntime>,
    key: BindIdentity,
    seen: std::sync::Mutex<Vec<(crate::retention::HeldAtDeletion, bool)>>,
}

#[async_trait::async_trait]
impl crate::retention::WithdrawBeforeDelete for SeenWithdrawals {
    async fn withdraw_before_delete(&self, calls: Vec<crate::retention::HeldAtDeletion>) {
        let there = self.runtime.class_of(&self.key).unwrap().is_some();
        self.seen
            .lock()
            .unwrap()
            .extend(calls.into_iter().map(|call| (call, there)));
    }
}

fn finished_with_held_calls(retention: Option<u64>) -> [Record; 9] {
    use broca_protocol::ToolCallId;
    use broca_session_store::record::{CallOutcome, ToolHeld, ToolIntent, ToolOutcome};
    let intent = |id: &str| {
        Record::ToolIntent(ToolIntent {
            run_id: "r1".into(),
            batch_id: "b".into(),
            tool_call_id: ToolCallId(id.into()),
            tool_name: Some("ask".into()),
            module_id: Some("tools".into()),
            args_digest: broca_session_store::codec::Digest([0; 32]),
            args: None,
            call_key: Some(format!("lineage:{id}")),
            approval_digest: None,
            dispatched_at_ms: Some(STARTED_MS),
            schema_pin: None,
            hooks: None,
            key_derived: None,
            tool_route: None,
            wake_at_ms: None,
        })
    };
    let held = |id: &str| {
        Record::ToolHeld(ToolHeld {
            batch_id: "b".into(),
            tool_call_id: ToolCallId(id.into()),
            call_key: format!("lineage:{id}"),
            module: "tools".into(),
            reason: "running".into(),
            detail_digest: None,
            held_at_ms: STARTED_MS,
            sequential: false,
        })
    };
    let outcome = |id: &str, outcome: CallOutcome| {
        Record::ToolOutcome(ToolOutcome {
            yielded_by: None,
            display_fact: None,
            activity_watermark_ms: None,
            unsent_intent_key: None,
            run_id: "r1".into(),
            batch_id: "b".into(),
            tool_call_id: ToolCallId(id.into()),
            outcome,
            result_digest: broca_session_store::codec::Digest([0; 32]),
            is_error: false,
            reason: Some("provider_held_cancelled".into()),
            finished_at_ms: Some(ENDED_MS),
            detail: None,
            hooks: None,
            call_key: None,
        })
    };
    [
        store_start("r1", retention, STARTED_MS),
        intent("done"),
        intent("open"),
        held("done"),
        held("open"),
        outcome("done", CallOutcome::Completed),
        outcome("open", CallOutcome::Interrupted),
        Record::RunEnd(RunEnd {
            reason: RunFinishReason::Cancelled,
            ..match store_end("r1", ENDED_MS) {
                Record::RunEnd(end) => end,
                _ => unreachable!(),
            }
        }),
        store_billed("r1"),
    ]
}

/// A provider keeps running a held call after the session's routes close, and nothing collects
/// its result once the session is gone, so a deletion first withdraws every call a provider
/// still holds, while the ledger still names it. A held call that completed owes nothing.
#[tokio::test]
async fn a_deletion_withdraws_the_calls_a_provider_still_holds_first() {
    let rig = Rig::new("withdraw-first", Duration::from_secs(600)).await;
    let key = rig.key("held");
    let records = finished_with_held_calls(None);
    rig.seed_in(StorageClass::Durable, &key, &records, false)
        .await;
    let seen = Arc::new(SeenWithdrawals {
        runtime: rig.runtime.clone(),
        key: key.clone(),
        seen: Default::default(),
    });
    rig.service.set_withdraw_before_delete(seen.clone());
    let deleted = rig
        .service
        .delete_store_session_for_operator(&rig.runtime, &key, DEADLINE_MS, false)
        .await
        .unwrap();
    assert_eq!(deleted, crate::retention::store::OperatorDeletion::Deleted);
    assert!(!rig.holds(&key) && rig.runtime.class_of(&key).unwrap().is_none());
    assert_eq!(
        *seen.seen.lock().unwrap(),
        [(
            crate::retention::HeldAtDeletion {
                module: "tools".into(),
                call_key: "lineage:open".into(),
                // The run's plan names no session identity for any module.
                session_identity: false,
            },
            true,
        )],
        "only the call still held is withdrawn, before the session is deleted"
    );
}

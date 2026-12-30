use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use cortexkit_doctor::runner::{self, Options};
use cortexkit_doctor::Mode;
use serde_json::{json, Value};
use subc_protocol::session::ModuleControlRequest;
use subc_protocol::{Flags, Frame, FrameType, Priority, RouteTarget};
use tokio::net::tcp::OwnedWriteHalf;
use tokio::sync::{mpsc, Mutex};
use tokio::task::JoinHandle;

use super::{Machine, Reap};
use broca_module_serve::held_runtime::LATE_RESULTS_DB;
use broca_module_serve::start_databases::{database_damaged_read_only, note_failed_start};

#[path = "../../common/interrupted_sqlite.rs"]
mod interrupted_sqlite;

const DECISIONS: &str = "system-one.db";
const DECISION_FAULT: &str = "Model Runner refuses decision requests: repair the damaged system-one.db file or move it with any system-one.db-wal, system-one.db-shm and system-one.db-journal files, then restart Model Runner.";
const BROKEN: [u8; 8192] = [0x5a; 8192];
// SQLite ignores an empty WAL and a cold journal whose first byte is zero.
const COLD_SIDES: [(&str, &[u8]); 3] = [
    ("-wal", b""),
    ("-shm", b"shm"),
    ("-journal", b"\0cold journal"),
];

fn homes(machine: &Machine) -> (PathBuf, PathBuf, PathBuf) {
    let data = machine.0.join("doctor-data");
    let state = data.join("cortexkit/broca");
    let config = machine.0.join("config");
    (data, state, config)
}

fn seed(machine: &Machine) -> PathBuf {
    let (_, state, config) = homes(machine);
    std::fs::create_dir_all(config.join("cortexkit")).unwrap();
    std::fs::write(
        config.join("cortexkit/broca.jsonc"),
        serde_json::to_vec(&crate::stored_log::plain_storage()).unwrap(),
    )
    .unwrap();
    std::fs::create_dir_all(state.join("catalog")).unwrap();
    std::fs::write(
        state.join("catalog/fusiform-lkg.json"),
        include_bytes!("../../fixtures/fusiform-lkg-minimal.json"),
    )
    .unwrap();
    state
}

fn doctor(machine: &Machine) -> BTreeMap<String, String> {
    let (data, _, config) = homes(machine);
    let options = Options::new().with_data_home(data).with_config_home(config);
    runner::check(env!("CARGO_BIN_EXE_ck-broca"), Mode::Quick, &options)
        .unwrap()
        .findings()
        .iter()
        .map(|finding| {
            (
                finding.id().as_str().to_owned(),
                finding.summary().to_owned(),
            )
        })
        .collect()
}

struct Boot {
    _child: Reap,
    listener: JoinHandle<()>,
    reader: JoinHandle<()>,
    writer: Arc<Mutex<OwnedWriteHalf>>,
    replies: mpsc::UnboundedReceiver<Frame>,
    corr: u64,
}

impl Drop for Boot {
    fn drop(&mut self) {
        self.reader.abort();
        self.listener.abort();
    }
}

impl Boot {
    async fn start(machine: &Machine, model_url: &str) -> Self {
        let (_, state, _) = homes(machine);
        let ready = || machine.log_lines_containing("startup ready").len();
        let before = ready();
        let (listener, registered) =
            crate::ungated_daemon::spawn_with_control(&machine.connection_file()).await;
        let child = Reap(
            broca_test_support::retry_executable_file_busy(|| {
                machine
                    .command("damage")
                    .env("BROCA_STATE_ROOT", &state)
                    .env("BROCA_PROVIDER_BASE_URL", model_url)
                    .spawn()
            })
            .unwrap(),
        );
        let (mut reader, writer) = tokio::time::timeout(Duration::from_secs(10), registered)
            .await
            .unwrap_or_else(|_| panic!("register: {}", machine.stderr("damage")))
            .expect("registered Model Runner")
            .into_split();
        let (out, replies) = mpsc::unbounded_channel();
        let writer = Arc::new(Mutex::new(writer));
        let response_wire = writer.clone();
        let reader = tokio::spawn(async move {
            while let Ok(Some(frame)) = subc_transport::read_frame(&mut reader).await {
                let (ty, body) = match frame.header.ty {
                    FrameType::Ping => (FrameType::Pong, vec![]),
                    FrameType::Request => {
                        let body: Value = serde_json::from_slice(&frame.body).unwrap();
                        if body["op"] == "catalog.update" {
                            (FrameType::Response, br#"{"op":"catalog.update"}"#.to_vec())
                        } else {
                            (FrameType::Error, br#"{"code":"unknown_method","message":"no services in the stand-in"}"#.to_vec())
                        }
                    }
                    FrameType::Response | FrameType::Error => {
                        if out.send(frame).is_err() {
                            break;
                        }
                        continue;
                    }
                    _ => continue,
                };
                let reply = Frame::build(
                    ty,
                    flags(),
                    frame.header.channel,
                    frame.header.epoch,
                    frame.header.corr,
                    body,
                )
                .unwrap();
                if subc_transport::write_frame(&mut *response_wire.lock().await, &reply)
                    .await
                    .is_err()
                {
                    break;
                }
            }
        });
        broca_test_support::wait_until("Model Runner ready after opening databases", || async {
            if ready() > before {
                Ok(())
            } else {
                Err(machine.stderr("damage"))
            }
        })
        .await;
        Self {
            _child: child,
            listener,
            reader,
            writer,
            replies,
            corr: 100,
        }
    }

    async fn request(&mut self, channel: u16, body: Value) -> (FrameType, Value) {
        self.corr += 1;
        let request = Frame::build(
            FrameType::Request,
            flags(),
            channel,
            u32::from(channel != 0),
            self.corr,
            serde_json::to_vec(&body).unwrap(),
        )
        .unwrap();
        subc_transport::write_frame(&mut *self.writer.lock().await, &request)
            .await
            .unwrap();
        let reply = tokio::time::timeout(Duration::from_secs(10), self.replies.recv())
            .await
            .unwrap()
            .expect("reply");
        assert_eq!(reply.header.corr, self.corr, "{body}");
        let body = serde_json::from_slice(&reply.body).unwrap();
        (reply.header.ty, body)
    }

    async fn health(&mut self) -> Value {
        let (ty, body) = self.request(0, json!({"op":"health.check"})).await;
        assert_eq!(ty, FrameType::Response, "{body}");
        body
    }

    async fn bind(&mut self, channel: u16, role: &str, target: RouteTarget, root: &Path) {
        let bind = ModuleControlRequest::RouteBind {
            route_channel: channel,
            epoch: 1,
            target,
            identity: subc_protocol::BindIdentity::new("runner", "damage-test"),
            principal: None,
            consumer_capabilities: None,
            admission_facts: None,
            scope: None,
            role_versions: Some(BTreeMap::from([(role.into(), "v1".into())])),
            call_mode: (role == "tool-provider")
                .then_some(subc_protocol::call_mode::CallMode::Codemode),
        };
        let mut bind = serde_json::to_value(bind).unwrap();
        bind["identity"]["project_root"] = json!(root);
        let (ty, body) = self.request(0, bind).await;
        assert_eq!(ty, FrameType::Response, "{role}: {body}");
    }
}

fn flags() -> Flags {
    Flags::new(false, Priority::Passive, false)
}

fn management() -> RouteTarget {
    RouteTarget::ManagementSurface {
        module_id: "broca".into(),
    }
}

fn tools() -> RouteTarget {
    RouteTarget::ToolProvider {
        module_id: "broca".into(),
    }
}

fn assert_decision_files_unchanged(state: &Path) {
    assert_eq!(std::fs::read(state.join(DECISIONS)).unwrap(), BROKEN);
    for (suffix, bytes) in COLD_SIDES {
        assert_eq!(
            std::fs::read(state.join(format!("{DECISIONS}{suffix}"))).unwrap(),
            bytes
        );
    }
    assert!(kept_files(state, DECISIONS).is_empty());
}

fn kept_files(state: &Path, database: &str) -> Vec<String> {
    std::fs::read_dir(state)
        .unwrap()
        .filter_map(|entry| {
            let name = entry.unwrap().file_name();
            broca_module_serve::start_databases::is_set_aside(&name, database)
                .then(|| name.into_string().unwrap())
        })
        .collect()
}

fn damage_table_page(path: &Path, table: &str) -> Vec<u8> {
    let connection = rusqlite::Connection::open(path).unwrap();
    let page_size: u32 = connection
        .pragma_query_value(None, "page_size", |row| row.get(0))
        .unwrap();
    let page: u32 = connection
        .query_row(
            "SELECT rootpage FROM sqlite_schema WHERE type = 'table' AND name = ?1",
            [table],
            |row| row.get(0),
        )
        .unwrap();
    drop(connection);
    assert!(page > 1, "leave the database header and schema readable");
    let mut damaged = std::fs::read(path).unwrap();
    let start = (page as usize - 1) * page_size as usize;
    damaged[start] = 0x5a;
    std::fs::write(path, &damaged).unwrap();
    assert!(!database_damaged_read_only(path, false));
    assert!(database_damaged_read_only(path, true));
    damaged
}

#[tokio::test]
async fn failed_start_recheck_remembers_decision_damage_beyond_the_schema() {
    let machine = Machine::new("decision-damage-from-failed-start");
    let state = seed(&machine);
    let path = state.join(DECISIONS);
    drop(broca_store::SystemOneStore::open(&path).unwrap());
    let connection = rusqlite::Connection::open(&path).unwrap();
    connection
        .execute_batch("CREATE TABLE fixture (body TEXT); INSERT INTO fixture VALUES ('kept');")
        .unwrap();
    drop(connection);
    let damaged = damage_table_page(&path, "fixture");
    // Opening the writer does not read this table. Startup only detects its damage during the
    // full database check requested by the failed-start marker.
    drop(broca_store::SystemOneStore::open(&path).unwrap());
    let error =
        rusqlite::Connection::open_with_flags(&path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
            .unwrap()
            .query_row("SELECT body FROM fixture", [], |row| {
                row.get::<_, String>(0)
            })
            .unwrap_err();
    note_failed_start(&state, &error);
    let marker = state.join("check-databases");
    assert!(marker.exists());

    let mut boot = Boot::start(&machine, "http://127.0.0.1:1").await;
    assert!(!marker.exists());
    let health = boot.health().await;
    assert_eq!(health["status"], "degraded", "{health}");
    assert!(health["detail"].as_str().unwrap().contains(DECISION_FAULT));
    boot.bind(7, "classifier", management(), &machine.0).await;
    let (ty, refused) = boot
        .request(7, json!({"method":"classify.run","params":{}}))
        .await;
    assert_eq!(ty, FrameType::Error, "{refused}");
    assert_eq!(refused["code"], "store_damaged");
    assert_eq!(std::fs::read(&path).unwrap(), damaged);
    assert!(kept_files(&state, DECISIONS).is_empty());
}

#[tokio::test]
async fn late_results_damage_found_by_writer_is_kept_with_the_journal_and_rebuilt() {
    let machine = Machine::new("late-results-damage-found-by-writer");
    let state = seed(&machine);
    let path = state.join(LATE_RESULTS_DB);
    drop(broca_module::late_results_store::LateResultsStore::open(&path).unwrap());
    let connection = rusqlite::Connection::open(&path).unwrap();
    connection
        .execute_batch(
            "INSERT INTO receipts (provider, custodian, call_key, event_id, kind, disposition)
             VALUES ('test-provider', 'broca', 'call', 'event', 'result', 'settled');",
        )
        .unwrap();
    drop(connection);
    // The writable open tries to delete this orphaned receipt after reading the intact schema.
    let damaged = damage_table_page(&path, "receipts");
    let journal = b"\0cold journal";
    let journal_path = path.with_extension("db-journal");
    std::fs::write(&journal_path, journal).unwrap();
    let error = broca_module::late_results_store::LateResultsStore::open(&path)
        .err()
        .expect("the real writer must reject the damaged receipts page");
    assert!(error.contains("disk image is malformed"), "{error}");
    assert_eq!(std::fs::read(&path).unwrap(), damaged);
    assert_eq!(std::fs::read(&journal_path).unwrap(), journal);

    let mut boot = Boot::start(&machine, "http://127.0.0.1:1").await;
    let kept = kept_files(&state, LATE_RESULTS_DB);
    assert_eq!(kept.len(), 1, "{kept:?}");
    assert_eq!(std::fs::read(state.join(&kept[0])).unwrap(), damaged);
    assert_eq!(
        std::fs::read(state.join(format!("{}-journal", kept[0]))).unwrap(),
        journal
    );
    assert!(!std::fs::read_dir(&state).unwrap().any(|entry| entry
        .unwrap()
        .file_name()
        .to_string_lossy()
        .starts_with("late-results.db.unreadable-")));
    let health = boot.health().await;
    assert_eq!(health["status"], "degraded", "{health}");
    assert!(doctor(&machine).contains_key("store.replaced_late_results"));
    broca_test_support::wait_until("late-results rebuild completes", || async {
        let done = machine.log_lines_containing("late-results intake rebuilt from session storage");
        if done.is_empty() {
            Err(machine.stderr("damage"))
        } else {
            Ok(())
        }
    })
    .await;
    assert!(!database_damaged_read_only(&path, true));
}

#[tokio::test]
async fn interrupted_growing_commit_recovers_both_rollback_stores_at_start() {
    let machine = Machine::new("interrupted-growing-commit");
    let state = seed(&machine);
    let decisions = state.join(DECISIONS);
    let late = state.join(LATE_RESULTS_DB);
    drop(broca_store::SystemOneStore::open(&decisions).unwrap());
    drop(broca_module::late_results_store::LateResultsStore::open(&late).unwrap());
    for path in [&decisions, &late] {
        let connection = rusqlite::Connection::open(path).unwrap();
        connection
            .execute_batch(
                "CREATE TABLE fixture (id INTEGER PRIMARY KEY, body TEXT);
            INSERT INTO fixture VALUES (1, 'kept'), (2, 'also kept');",
            )
            .unwrap();
        drop(connection);
        let original = std::fs::read(path).unwrap();
        let (cut, journal) = interrupted_sqlite::growing_commit_cut(&original);
        std::fs::write(path, &cut).unwrap();
        let journal_path = path.with_extension("db-journal");
        std::fs::write(&journal_path, &journal).unwrap();
        let error =
            rusqlite::Connection::open_with_flags(path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
                .unwrap()
                .query_row("SELECT body FROM fixture", [], |row| {
                    row.get::<_, String>(0)
                })
                .unwrap_err();
        assert_eq!(
            error.sqlite_error().unwrap().extended_code,
            rusqlite::ffi::SQLITE_READONLY_ROLLBACK
        );
        let checked = doctor(&machine);
        assert!(!checked.contains_key("store.damaged_decisions"));
        assert_eq!(std::fs::read(path).unwrap(), cut);
        assert_eq!(std::fs::read(journal_path).unwrap(), journal);
    }

    let mut boot = Boot::start(&machine, "http://127.0.0.1:1").await;
    let health = boot.health().await;
    assert_eq!(health["status"], "ok", "{health}");
    for path in [&decisions, &late] {
        assert!(!path.with_extension("db-journal").exists());
        assert!(kept_files(&state, path.file_name().unwrap().to_str().unwrap()).is_empty());
        let connection =
            rusqlite::Connection::open_with_flags(path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
                .unwrap();
        let rows: String = connection
            .query_row(
                "SELECT group_concat(body, ',') FROM (SELECT body FROM fixture ORDER BY id)",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(rows, "kept,also kept");
    }
    assert!(!doctor(&machine).contains_key("store.damaged_decisions"));
}

#[tokio::test]
async fn interrupted_growing_commit_still_reports_damage_after_rollback() {
    let machine = Machine::new("growing-commit-with-damage");
    let state = seed(&machine);
    let decisions = state.join(DECISIONS);
    let late = state.join(LATE_RESULTS_DB);
    drop(broca_store::SystemOneStore::open(&decisions).unwrap());
    drop(broca_module::late_results_store::LateResultsStore::open(&late).unwrap());
    let mut rolled_back = Vec::new();
    for path in [&decisions, &late] {
        let mut original = std::fs::read(path).unwrap();
        // The commit cannot repair pre-existing damage. SQLite restores the old page count
        // but the header remains invalid, so we can tell that SQLite applied the journal.
        original[0] = 0xff;
        let (cut, journal) = interrupted_sqlite::growing_commit_cut(&original);
        std::fs::write(path, &cut).unwrap();
        std::fs::write(path.with_extension("db-journal"), &journal).unwrap();
        rolled_back.push(original);
    }
    assert!(!doctor(&machine).contains_key("store.damaged_decisions"));

    let mut boot = Boot::start(&machine, "http://127.0.0.1:1").await;
    let health = boot.health().await;
    assert_eq!(health["status"], "degraded", "{health}");
    let detail = health["detail"].as_str().unwrap();
    assert!(detail.contains(DECISION_FAULT), "{health}");
    assert!(
        detail.contains("Model Runner replaced late-results.db"),
        "{health}"
    );
    assert!(!decisions.with_extension("db-journal").exists());
    assert_eq!(std::fs::read(decisions).unwrap(), rolled_back[0]);
    assert!(kept_files(&state, DECISIONS).is_empty());
    let kept = kept_files(&state, LATE_RESULTS_DB);
    assert_eq!(kept.len(), 1, "{kept:?}");
    assert_eq!(std::fs::read(state.join(&kept[0])).unwrap(), rolled_back[1]);
    assert!(!late.with_extension("db-journal").exists());

    boot.bind(7, "classifier", management(), &machine.0).await;
    let (ty, refused) = boot
        .request(7, json!({"method":"classify.run","params":{}}))
        .await;
    assert_eq!(ty, FrameType::Error, "{refused}");
    assert_eq!(refused["code"], "store_damaged");
    let checked = doctor(&machine);
    assert_eq!(checked["store.damaged_decisions"], DECISION_FAULT);
    assert!(checked.contains_key("store.replaced_late_results"));
}

/// Use the actual process for both starts, so the test detects a reset hidden by a fresh handle.
#[tokio::test]
async fn damaged_decision_database_keeps_bytes_and_routes_across_restarts() {
    let machine = Machine::new("damaged-decisions");
    let state = seed(&machine);
    let path = state.join(DECISIONS);
    drop(broca_store::SystemOneStore::open(&path).unwrap());
    let repaired = std::fs::read(&path).unwrap();
    std::fs::write(&path, BROKEN).unwrap();
    for (suffix, bytes) in COLD_SIDES {
        std::fs::write(state.join(format!("{DECISIONS}{suffix}")), bytes).unwrap();
    }
    let provider_url = "http://127.0.0.1:1";
    for _ in 0..2 {
        let mut boot = Boot::start(&machine, provider_url).await;
        assert_decision_files_unchanged(&state);
        let health = boot.health().await;
        assert_eq!(health["status"], "degraded", "{health}");
        assert!(health["detail"].as_str().unwrap().contains(DECISION_FAULT));
        assert_eq!(doctor(&machine)["store.damaged_decisions"], DECISION_FAULT);
        for (channel, role, method) in [
            (7, "classifier", "classify.run"),
            (8, "extractor", "extract.run"),
        ] {
            boot.bind(channel, role, management(), &machine.0).await;
            let (ty, describe) = boot
                .request(channel, json!({"method":"role.describe"}))
                .await;
            assert_eq!(ty, FrameType::Response, "{describe}");
            let (ty, refused) = boot
                .request(channel, json!({"method":method,"params":{}}))
                .await;
            assert_eq!(ty, FrameType::Error, "{refused}");
            assert_eq!(refused["code"], "store_damaged");
            assert_eq!(refused["message"], DECISION_FAULT);
            assert_eq!(refused["detail"]["class"], "permanent");
            assert_eq!(refused["detail"]["retryable"], false);
            let decoded: cortexkit_role_classifier::errors::Refusal =
                serde_json::from_value(refused).unwrap();
            assert_eq!(decoded.code, "store_damaged");
        }
        boot.bind(9, "tool-provider", tools(), &machine.0).await;
        let (ty, catalog) = boot
            .request(9, json!({"name":"tool.catalog","arguments":{"params":{}}}))
            .await;
        assert_eq!(ty, FrameType::Response, "{catalog}");
        for name in ["llm_classify", "llm_extract"] {
            let (ty, refused) = boot.request(9, json!({"name":name,"arguments":{}})).await;
            assert_eq!(ty, FrameType::Error, "{refused}");
            assert_eq!(refused["code"], "store_damaged");
            assert_eq!(refused["message"], DECISION_FAULT);
            assert_eq!(refused["detail"]["class"], "permanent");
            assert_eq!(refused["detail"]["retryable"], false);
            assert_eq!(refused["detail"]["no_spend"], true);
        }
        assert_decision_files_unchanged(&state);
    }

    for suffix in ["-wal", "-shm", "-journal"] {
        let kept = state.join(format!("decision-inspection{suffix}"));
        std::fs::rename(state.join(format!("{DECISIONS}{suffix}")), kept).unwrap();
    }
    std::fs::write(&path, repaired).unwrap();
    for moved in [false, true] {
        if moved {
            std::fs::rename(&path, state.join("decision-inspection.db")).unwrap();
        }
        let mut boot = Boot::start(&machine, provider_url).await;
        let health = boot.health().await;
        assert_eq!(health["status"], "ok", "{health}");
        assert!(!doctor(&machine).contains_key("store.damaged_decisions"));
        assert!(path.exists());
        boot.bind(7, "classifier", management(), &machine.0).await;
        let (ty, body) = boot
            .request(7, json!({"method":"classify.run","params":{}}))
            .await;
        assert_eq!(ty, FrameType::Error, "{body}");
        assert_eq!(body["code"], "scope_required");
    }
}

#[tokio::test]
async fn startup_replaces_other_damaged_databases_and_health_and_doctor_name_the_losses() {
    let machine = Machine::new("replaced-databases");
    let state = seed(&machine);
    for file in ["run-index.db", "grants.db", "late-results.db"] {
        std::fs::write(state.join(file), BROKEN).unwrap();
    }
    for (suffix, bytes) in COLD_SIDES {
        std::fs::write(state.join(format!("late-results.db{suffix}")), bytes).unwrap();
    }
    let mut boot = Boot::start(&machine, "http://127.0.0.1:1").await;
    let health = boot.health().await;
    assert_eq!(health["status"], "degraded", "{health}");
    let detail = health["detail"].as_str().unwrap();
    let findings = doctor(&machine);
    for (file, id, loss) in [
        (
            "run-index.db",
            "store.replaced_run_index",
            "Spending Tracker had not read",
        ),
        (
            "grants.db",
            "store.replaced_grants",
            "saved permissions for model tools",
        ),
        (
            "late-results.db",
            "store.replaced_late_results",
            "finished runs that started more than seven days ago",
        ),
    ] {
        assert!(detail.contains(loss), "{health}");
        assert!(findings[id].contains(loss), "{findings:?}");
        let kept = kept_files(&state, file);
        assert_eq!(kept.len(), 1, "{file}: {kept:?}");
        assert_eq!(std::fs::read(state.join(&kept[0])).unwrap(), BROKEN);
        assert_eq!(
            &std::fs::read(state.join(file)).unwrap()[..16],
            b"SQLite format 3\0"
        );
        if file == "run-index.db" {
            assert!(detail.contains(kept[0].split_once(".damaged-").unwrap().1));
        }
        if file == "late-results.db" {
            for (suffix, bytes) in COLD_SIDES {
                assert_eq!(
                    std::fs::read(state.join(format!("{}{suffix}", kept[0]))).unwrap(),
                    bytes
                );
            }
        }
    }
    boot.bind(7, "classifier", management(), &machine.0).await;
    assert_eq!(
        boot.request(7, json!({"method":"role.describe"})).await.0,
        FrameType::Response
    );
}

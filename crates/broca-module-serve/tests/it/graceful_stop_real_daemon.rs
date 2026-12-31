//! A SIGTERM to the real `ck-broca` while a run's tool call is running lets that call finish.
//!
//! The real daemon supervises the real `ck-broca` and the `fake-aft-stub` tool module; the model
//! is a local HTTP server replaying OpenAI chat SSE: a tool call first, then a text answer. The
//! tool holds its call for a few seconds, well inside the module's shutdown grace. broca is
//! sent SIGTERM while the stub holds the call. The run must then finish that call and record
//! its result `completed`, make no second model request, and end `Interrupted`, never
//! `Cancelled` and with nothing left `outcome_unknown`.
//!
//! Also exercises `ck module restart`: the channel-0 drain must start the boundary stop before
//! GOODBYE starts the final grace. Windows checks the supported operator restart and owned
//! process-cut paths instead of delivering POSIX signals.
#![cfg(any(unix, windows))]

use broca_session_store::record::Record;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use broca_protocol::caller::RunFinishReason;
use broca_session_store::record::CallOutcome;
use serde_json::Value;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::process::{Child, Command};
use tokio::time::{sleep, Instant};

/// The first model response: one call to the `slow` tool, carrying the delay the stub holds the
/// call for and a tag the test finds the call by in the stub's event log. The 3 s delay is long
/// enough that the SIGTERM certainly lands while the call runs, and far inside the module's
/// 10 s shutdown grace.
const TOOL_CALL_SSE: &str = concat!(
    "data: {\"id\":\"chatcmpl-stop\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\"}}]}\n\n",
    "data: {\"id\":\"chatcmpl-stop\",\"choices\":[{\"index\":0,\"delta\":{\"tool_calls\":[{\"index\":0,\"id\":\"call_slow\",\"type\":\"function\",\"function\":{\"name\":\"slow\",\"arguments\":\"{\\\"delay_ms\\\":3000,\\\"tag\\\":\\\"graceful-stop\\\"}\"}}]}}]}\n\n",
    "data: {\"id\":\"chatcmpl-stop\",\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"tool_calls\"}]}\n\n",
    "data: [DONE]\n\n",
);

/// Any later model response: a plain answer. A run that ignored the stop would ask for it.
const TEXT_SSE: &str = concat!(
    "data: {\"id\":\"chatcmpl-done\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":\"done\"}}]}\n\n",
    "data: {\"id\":\"chatcmpl-done\",\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}\n\n",
    "data: [DONE]\n\n",
);

fn sibling_bin(name: &str, env_key: &str) -> PathBuf {
    broca_test_support::subc_bin(name, env_key)
}

/// A gated run exports `BROCA_REQUIRE_SUBC`, which turns a missing daemon binary from a loud
/// skip into a failure.
fn require_subc() -> bool {
    std::env::var_os("BROCA_REQUIRE_SUBC").is_some()
}

/// Serves `TOOL_CALL_SSE` to the first request and `TEXT_SSE` to every later one, counting them.
async fn serve_model(requests: Arc<AtomicUsize>) -> String {
    serve_recording_model(requests, Arc::new(std::sync::Mutex::new(Vec::new())), 3000).await
}

async fn serve_recording_model(
    requests: Arc<AtomicUsize>,
    bodies: Arc<std::sync::Mutex<Vec<Vec<u8>>>>,
    delay_ms: u64,
) -> String {
    let listener = tokio::net::TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))
        .await
        .expect("bind the model server");
    let url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let requests = Arc::clone(&requests);
            let bodies = bodies.clone();
            tokio::spawn(async move {
                let mut reader = BufReader::new(stream);
                let mut content_length = 0usize;
                loop {
                    let mut line = String::new();
                    if reader.read_line(&mut line).await.unwrap_or(0) == 0 {
                        return;
                    }
                    if line == "\r\n" || line == "\n" {
                        break;
                    }
                    if let Some(value) = line.to_ascii_lowercase().strip_prefix("content-length:") {
                        content_length = value.trim().parse().unwrap_or(0);
                    }
                }
                let mut body = vec![0u8; content_length];
                if reader.read_exact(&mut body).await.is_err() {
                    return;
                }
                bodies.lock().unwrap().push(body);
                let sse = if requests.fetch_add(1, Ordering::SeqCst) == 0 {
                    TOOL_CALL_SSE.replace("3000", &delay_ms.to_string())
                } else {
                    TEXT_SSE.to_owned()
                };
                let mut stream = reader.into_inner();
                let head = format!(
                    "HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
                    sse.len()
                );
                let _ = stream.write_all(head.as_bytes()).await;
                let _ = stream.write_all(sse.as_bytes()).await;
                let _ = stream.shutdown().await;
            });
        }
    });
    url
}

struct Rig {
    daemon: Child,
    dir: PathBuf,
    connection_file: PathBuf,
    events: PathBuf,
    #[cfg(unix)]
    ck_cli: PathBuf,
    last_wait: std::sync::Mutex<String>,
}

impl Drop for Rig {
    fn drop(&mut self) {
        if std::thread::panicking() {
            eprintln!("last rig wait: {}", self.last_wait.lock().unwrap());
            eprintln!(
                "{}",
                broca_test_support::rig_log_diagnostics(
                    &self.dir.join("runtime/data-home/cortexkit"),
                    &self.dir.join("runtime/broca-state"),
                )
            );
        }
        broca_test_support::kill_and_reap_tree(&mut self.daemon);
        broca_test_support::dump_rig_process_logs_on_failure(&self.dir, "daemon");
        broca_test_support::remove_rig_dir(&self.dir);
    }
}

impl Rig {
    fn observe_wait(&self, observation: impl Into<String>) {
        *self.last_wait.lock().unwrap() = observation.into();
    }

    async fn start(model_url: &str) -> Option<Self> {
        // Periodic health eviction would race the manual restart under test. Drain probes
        // are direct health.check calls and ignore this cadence.
        Self::start_with_health(
            model_url,
            serde_json::json!({
                "cadence_ms": 3600000, "deadline_ms": 5000, "failure_threshold": 3
            }),
        )
        .await
    }

    async fn start_with_health(model_url: &str, health: Value) -> Option<Self> {
        let subc_source = sibling_bin("ck-subc", "SUBC_CORE_BIN");
        let fake_aft = sibling_bin("fake-aft-stub", "FAKE_AFT_STUB_BIN");
        for bin in [&subc_source, &fake_aft] {
            if !bin.exists() {
                assert!(
                    !require_subc(),
                    "graceful_stop_real_daemon: {bin:?} is missing, but BROCA_REQUIRE_SUBC \
                     requires it"
                );
                println!(
                    "SKIP graceful_stop_real_daemon: {bin:?} is missing. This reports `ok`; set \
                     BROCA_REQUIRE_SUBC=1 to make it a failure instead."
                );
                return None;
            }
        }
        #[cfg(unix)]
        let ck_source = subc_source.with_file_name(format!("ck{}", std::env::consts::EXE_SUFFIX));
        #[cfg(unix)]
        let (subc_core, ck_cli) = broca_test_support::ckdev_binary_with_companion(
            &subc_source,
            &ck_source,
            broca_test_support::scratch_root(),
        );
        #[cfg(windows)]
        let subc_core =
            broca_test_support::ckdev_binary(&subc_source, broca_test_support::scratch_root());
        std::env::remove_var("SUBC_MODULE_ID");
        std::env::remove_var("SUBC_LAUNCH_NONCE");

        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let dir = broca_test_support::scratch_root().join(format!(
            "broca-graceful-stop-e2e-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        broca_test_support::remove_rig_dir(&dir);
        let config_home = dir.join("config");
        let runtime_dir = dir.join("runtime");
        let config_path = config_home.join("cortexkit").join("subc.jsonc");
        std::fs::create_dir_all(config_path.parent().unwrap()).unwrap();
        std::fs::create_dir_all(&runtime_dir).unwrap();
        broca_test_support::save_verified_model_list(
            &runtime_dir.join("data-home"),
            &runtime_dir.join("data-home/cortexkit/broca"),
        );
        let events = dir.join("aft-events.jsonl");
        let config = serde_json::json!({
            "version": 1,
            "modules": {
                "broca": {
                    "program": broca_test_support::ckdev_binary(
                        env!("CARGO_BIN_EXE_ck-broca"),
                        broca_test_support::scratch_root(),
                    ),
                    "args": [],
                    "env": {
                        "BROCA_STATE_ROOT": runtime_dir.join("data-home/cortexkit/broca"),
                        "BROCA_PROVIDER_BASE_URL": model_url,
                        "BROCA_TOOL_MODULE": "aft"
                    },
                    "enabled": true,
                    "health": health
                },
                "aft": {
                    "program": fake_aft,
                    "args": [],
                    "env": {
                        "FAKE_AFT_MODULE_ID": "aft",
                        "FAKE_AFT_TOOLS": "slow",
                        "FAKE_AFT_TOOLCALL_RESULT": "SLOW-DONE",
                        "FAKE_AFT_EVENTS_PATH": events
                    },
                    "enabled": true
                }
            }
        });
        // No deployment-key vault here: sessions are stored plain, so this test reads them back
        // from disk (`stored_log`).
        let broca_config = config_home.join("cortexkit/broca.jsonc");
        std::fs::write(
            &broca_config,
            serde_json::to_vec(&super::stored_log::plain_storage()).unwrap(),
        )
        .unwrap();
        let mut config = config;
        config["modules"]["broca"]["env"]["BROCA_CONFIG_PATH"] =
            broca_config.display().to_string().into();
        std::fs::write(&config_path, serde_json::to_vec_pretty(&config).unwrap()).unwrap();
        let connection_file = runtime_dir.join("subc-connection.json");
        let daemon = broca_test_support::retry_executable_file_busy(|| {
            broca_test_support::tokio_rig_command(&subc_core, &dir, "daemon")?
                .env("XDG_CONFIG_HOME", &config_home)
                .env("XDG_RUNTIME_DIR", &runtime_dir)
                .env("XDG_DATA_HOME", runtime_dir.join("data-home"))
                .env_remove("BROCA_STATE_ROOT")
                .env("SUBC_PORT", "0")
                .kill_on_drop(true)
                .spawn()
        })
        .expect("spawn ck-subc");
        let mut rig = Self {
            daemon,
            dir,
            connection_file,
            events,
            #[cfg(unix)]
            ck_cli,
            last_wait: std::sync::Mutex::new("waiting for broca to register".into()),
        };
        broca_test_support::wait_for_daemon_ready(
            &mut rig.daemon,
            &rig.connection_file,
            &rig.dir,
            &runtime_dir.join("data-home"),
            broca_subc::SubcConnection::connect,
        )
        .await;
        assert!(rig.wait_for_module_live().await, "broca never became live");
        Some(rig)
    }

    async fn wait_for_module_live(&self) -> bool {
        let probe = broca_protocol::BindIdentity::new(&self.dir, "probe", "graceful-stop");
        let deadline = Instant::now() + Duration::from_secs(15);
        while Instant::now() < deadline {
            match broca_subc::SubcConnection::connect(&self.connection_file).await {
                Ok(conn) => {
                    let opened = conn.route_open_management("broca", &probe).await;
                    self.observe_wait(format!("waiting for broca's management route: {opened:?}"));
                    if opened.is_ok() {
                        return true;
                    }
                }
                Err(error) => self.observe_wait(format!(
                    "waiting for broca's management route: connect {error:?}"
                )),
            }
            sleep(Duration::from_millis(50)).await;
        }
        false
    }

    fn state_root(&self) -> PathBuf {
        self.connection_file
            .parent()
            .unwrap()
            .join("data-home/cortexkit/broca")
    }

    /// The records of session `session` under `harness`, read from broca's session store;
    /// `None` while it doesn't exist. The rig's routes carry no scope, so the daemon keys the session
    /// under the unscoped root, whatever folder the bind named.
    async fn session_records(&self, harness: &str, session: &str) -> Option<Vec<Record>> {
        let key = broca_protocol::BindIdentity::new(
            broca_protocol::session::UNSCOPED_SESSION_ROOT,
            harness,
            session,
        );
        broca_records::session_storage::session_storage_class(
            &self.state_root(),
            &broca_core::session_addr(&key),
        )
        .unwrap()?;
        Some(super::stored_log::stored_records(&self.state_root(), &key).await)
    }

    async fn restart(&self) {
        #[cfg(unix)]
        self.restart_with_args(&[]).await;
        #[cfg(windows)]
        super::windows_supervisor::restart_broca(&self.connection_file, None).await;
    }

    /// Restart with an explicit drain ceiling. Returns how many restart drains of broca the
    /// daemon had already logged, so [`Self::restart_drain_verdict`] reads the line
    /// for this restart and never an earlier one. The count is taken before the request: this
    /// drain can't end before the restart is asked for.
    async fn restart_with_drain(&self, drain: Duration) -> usize {
        let earlier = self.restart_drain_lines().len();
        #[cfg(unix)]
        {
            let drain_ms = drain.as_millis().to_string();
            self.restart_with_args(&["--drain-ms", &drain_ms]).await;
        }
        #[cfg(windows)]
        super::windows_supervisor::restart_broca(&self.connection_file, Some(drain)).await;
        earlier
    }

    #[cfg(unix)]
    async fn restart_with_args(&self, extra: &[&str]) {
        // Use the CLI beside the daemon so the request and its drain policy are real, not
        // a test's imitation of module control frames. The CLI acknowledges initiation only.
        let child = broca_test_support::retry_executable_file_busy(|| {
            Command::new(&self.ck_cli)
                .env_remove("BROCA_STATE_ROOT")
                .env("XDG_CONFIG_HOME", self.dir.join("config"))
                .env("XDG_RUNTIME_DIR", self.connection_file.parent().unwrap())
                .env("XDG_DATA_HOME", self.dir.join("runtime/data-home"))
                .args(["module", "restart", "broca"])
                .args(extra)
                // `spawn` inherits stdio, unlike `output`; capture it for the failure message.
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .spawn()
        })
        .expect("spawn ck module restart broca");
        self.observe_wait("waiting for ck module restart broca acknowledgement");
        let output = broca_test_support::wait_for(
            "ck module restart broca acknowledgement",
            child.wait_with_output(),
            || self.restart_diagnostics(),
        )
        .await
        .expect("run ck module restart broca");
        assert!(output.status.success(), "ck restart failed: {output:?}");
    }

    #[cfg(windows)]
    fn force_stop_broca(&self) {
        super::windows_supervisor::live_child(
            &self.daemon,
            &self.dir.join("runtime/data-home"),
            "broca",
        )
        .expect("the rig supervises a live broca")
        .force_stop()
        .unwrap();
    }

    async fn health(&self) -> Value {
        broca_subc::SubcConnection::connect(&self.connection_file)
            .await
            .unwrap()
            .supervisor_health_probe("broca")
            .await
            .unwrap()
            .metrics
            .expect("real health.check includes metrics")
    }

    /// Binds the test session. A replacement broca answers health before it is ready, and until
    /// it is the daemon refuses routes to it with `module_warming`, so that refusal is waited
    /// out. Any other refusal fails the test with the rig's logs.
    async fn client(&self) -> broca_module_serve::SessionClient {
        broca_test_support::wait_until("broca ready to bind the test session", || async {
            let bound = broca_module_serve::SessionClient::bind(
                broca_subc::SubcConnection::connect(&self.connection_file)
                    .await
                    .unwrap(),
                "broca",
                broca_protocol::BindIdentity::new(
                    self.dir.join("project"),
                    "runner",
                    "restart-run",
                ),
            )
            .await;
            match bound {
                Ok(client) => Ok(client),
                Err(error) if error.code() == Some("module_warming") => Err(error.to_string()),
                Err(error) => {
                    eprintln!(
                        "{}",
                        super::session_client::rig_log_diagnostics(
                            &self.dir.join("runtime/data-home/cortexkit"),
                            &self.dir.join("runtime/broca-state"),
                        )
                    );
                    panic!("bind broca: {error:?}");
                }
            }
        })
        .await
    }

    async fn wait_for_tool(&self) {
        let deadline = Instant::now() + Duration::from_secs(30);
        while !self.stub_holds_the_call() {
            self.observe_wait(format!(
                "waiting for the tagged tool call; last stub events: {:?}",
                std::fs::read_to_string(&self.events)
            ));
            assert!(Instant::now() < deadline, "tool never received call");
            sleep(Duration::from_millis(25)).await;
        }
    }

    async fn wait_for_replacement(&self, launch: &Value) {
        self.wait_for_replacement_within(launch, broca_test_support::EVENT_HANG_GUARD)
            .await;
    }

    /// Wait up to `budget` for a replacement of `launch` that answers health. It may not be ready
    /// to serve routes yet; [`Self::client`] waits for that. A restart drain may run
    /// until its ceiling, so a test that reads the drain verdict afterwards passes a budget past
    /// that ceiling: a drain held to its ceiling then fails on `drained=false`, which names the
    /// cause, instead of on a replacement wait that ran out first.
    async fn wait_for_replacement_within(&self, launch: &Value, budget: Duration) {
        let description = format!("replacement of broca launch {launch}");
        self.observe_wait(format!("waiting for {description}; no health reply yet"));
        let replaced = tokio::time::timeout(budget, async {
            loop {
                let health = match broca_subc::SubcConnection::connect(&self.connection_file).await
                {
                    Ok(conn) => conn
                        .supervisor_health_probe("broca")
                        .await
                        .map_err(|e| format!("health: {e:?}")),
                    Err(error) => Err(format!("connect: {error:?}")),
                };
                self.observe_wait(format!(
                    "waiting for {description}; last observation: {health:?}"
                ));
                if health.ok().and_then(|h| h.metrics).is_some_and(|m| {
                    m["launch_id"]
                        .as_str()
                        .is_some_and(|id| Some(id) != launch.as_str())
                }) {
                    return;
                }
                sleep(Duration::from_millis(50)).await;
            }
        })
        .await;
        if replaced.is_err() {
            panic!(
                "timed out waiting for {description} after {budget:?}; {}",
                self.restart_diagnostics()
            );
        }
    }

    /// The daemon's own record of how broca's restart drain ended, read from its log.
    ///
    /// When a drain ends the daemon logs `module drain complete` with `drained=true` only if
    /// broca had no forwarded request in flight and every busy gauge it declared read zero;
    /// `drained=false` means the drain ceiling passed first and the daemon forced teardown.
    /// Read only after the replacement is routable: the daemon writes this record synchronously
    /// before replacing the module. A manual restart coalesced with a health-triggered restart
    /// has no second verdict; restarting without a registered connection can also skip draining.
    /// Waiting for those nonexistent records would turn a completed restart into a spurious hang.
    fn restart_drain_verdict(&self, earlier: usize) -> Result<(bool, String), String> {
        let lines = self.restart_drain_lines();
        let line = lines.into_iter().nth(earlier).ok_or_else(|| {
            format!(
                "broca was replaced without restart drain verdict #{earlier}; {}",
                self.restart_diagnostics()
            )
        })?;
        let drained = line
            .split_whitespace()
            .find_map(|field| field.strip_prefix("drained="))
            .ok_or_else(|| format!("the drain line carries no drained field: {line}"))?;
        Ok((drained == "true", line))
    }

    fn restart_diagnostics(&self) -> String {
        let lines = self.daemon_log_lines();
        let health = health_restart_evidence(&lines);
        let events: Vec<_> = lines
            .iter()
            .filter(|line| {
                line.contains("broca") || line.contains("drain") || line.contains("ERROR")
            })
            .collect();
        format!("{}; {health}; restart drain records: {:?}; daemon lifecycle/health/drain events (timestamps retained): {:?}",
            self.last_wait.lock().unwrap(), self.restart_drain_lines(), events)
    }

    /// Every `module drain complete` line for a restart of broca in the daemon's log, oldest
    /// first. The daemon writes `subc.<UTC day>.log` under `<data home>/cortexkit/run/logs`;
    /// each rig has its own data home, and every day's file is read in date order, so a test
    /// that runs across midnight still finds its line.
    fn restart_drain_lines(&self) -> Vec<String> {
        self.daemon_log_lines()
            .into_iter()
            .filter(|line| {
                line.contains("module drain complete;")
                    && line.contains(" module_id=broca ")
                    && line.contains(" reason=Restart ")
            })
            .collect()
    }

    fn daemon_log_lines(&self) -> Vec<String> {
        daemon_log_lines(&self.dir)
    }

    /// Whether the stub has received the tagged tool call, which it then holds.
    fn stub_holds_the_call(&self) -> bool {
        std::fs::read_to_string(&self.events)
            .unwrap_or_default()
            .lines()
            .filter_map(|line| serde_json::from_str::<Value>(line).ok())
            .any(|event| {
                event["kind"] == "request_received"
                    && event["body_json"]["arguments"]["tag"] == "graceful-stop"
            })
    }
}

fn health_restart_evidence(lines: &[String]) -> String {
    let for_broca = |line: &&String| {
        line.split_whitespace()
            .any(|field| field == "module_id=broca")
    };
    let failures: Vec<_> = lines
        .iter()
        .filter(for_broca)
        .filter(|line| {
            line.contains("health.check probe failed")
                || line.contains("module health threshold breached")
                || line.contains("critical module health alert")
                || line.contains("health restart budget exhausted")
        })
        .collect();
    let restarts: Vec<_> = lines
        .iter()
        .filter(for_broca)
        .filter(|line| line.contains("health-triggered module restart"))
        .collect();
    format!("observed broca periodic health failures/alerts: {failures:?}; observed broca health-triggered module restarts: {restarts:?}")
}

fn daemon_log_lines(dir: &Path) -> Vec<String> {
    let logs = dir.join("runtime/data-home/cortexkit/run/logs");
    let Ok(entries) = std::fs::read_dir(logs) else {
        return Vec::new();
    };
    let mut segments: Vec<PathBuf> = entries
        .flatten()
        .map(|entry| entry.path())
        .filter(|path| {
            path.file_name()
                .and_then(|name| name.to_str())
                .is_some_and(|name| name.starts_with("subc.") && name.ends_with(".log"))
        })
        .collect();
    segments.sort();
    segments
        .iter()
        .flat_map(|path| {
            std::fs::read_to_string(path)
                .unwrap_or_default()
                .lines()
                .map(str::to_owned)
                .collect::<Vec<_>>()
        })
        .collect()
}

#[test]
fn restart_health_evidence_reads_all_dated_logs_and_retains_timestamps() {
    let dir = broca_test_support::scratch_root().join("restart-health-evidence");
    let logs = dir.join("runtime/data-home/cortexkit/run/logs");
    std::fs::create_dir_all(&logs).unwrap();
    let failure =
        "2026-10-20T23:59:59Z WARN subc health.check probe failed module_id=broca detail=timeout";
    let restart =
        "2026-10-21T00:00:01Z WARN subc health-triggered module restart module_id=broca delay_ms=0";
    std::fs::write(logs.join("subc.2026-10-20.log"), failure).unwrap();
    std::fs::write(logs.join("subc.2026-10-21.log"), restart).unwrap();
    let evidence = health_restart_evidence(&daemon_log_lines(&dir));
    assert!(evidence.contains(failure), "{evidence}");
    assert!(evidence.contains(restart), "{evidence}");
}

#[test]
fn restart_health_evidence_does_not_infer_eviction_from_other_events() {
    let lines = [
        "INFO subc module drain complete; module_id=broca reason=Restart drained=true",
        "WARN subc health.check probe failed module_id=aft detail=timeout",
        "WARN subc health-triggered module restart module_id=broca-other delay_ms=0",
    ]
    .map(str::to_owned);
    assert_eq!(health_restart_evidence(&lines),
        "observed broca periodic health failures/alerts: []; observed broca health-triggered module restarts: []");
}

/// The last run end among `records`.
fn last_end(records: &[Record]) -> Option<&broca_session_store::record::RunEnd> {
    records.iter().rev().find_map(|record| match record {
        Record::RunEnd(end) => Some(end),
        _ => None,
    })
}

/// The live `ck-broca` pids the daemon supervises.
#[cfg(unix)]
fn broca_children(daemon_pid: u32) -> Vec<u32> {
    let out = std::process::Command::new("pgrep")
        .args(["-P", &daemon_pid.to_string(), "-x", "ckdev-broca"])
        .output()
        .expect("run pgrep");
    String::from_utf8_lossy(&out.stdout)
        .lines()
        .filter_map(|line| line.trim().parse().ok())
        .collect()
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unfinished_restore_keeps_the_control_connection_without_opening_chats() {
    blocked_restore_start_keeps_the_control_connection(
        "state-format",
        b"broca-restore-pending/v1:rr_synthetic",
    )
    .await;
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unreadable_restore_send_pointer_keeps_real_startup_diagnostic_only() {
    blocked_restore_start_keeps_the_control_connection("restore-sends.json", b"broken pointer")
        .await;
}

#[cfg(unix)]
async fn blocked_restore_start_keeps_the_control_connection(name: &str, evidence: &[u8]) {
    use broca_subc::SubcConnection;
    use subc_protocol::session::HealthStatus;
    let requests = Arc::new(AtomicUsize::new(0));
    let url = serve_model(requests.clone()).await;
    let Some(rig) = Rig::start_with_health(
        &url,
        serde_json::json!({
            "cadence_ms": 1000, "deadline_ms": 3000, "failure_threshold": 3
        }),
    )
    .await
    else {
        return;
    };
    let run = start_keyed_run(&rig, None).await;
    // A terminal precedes its billing acknowledgment. Wait for both before
    // comparing the entire log across a restart that must not write to it.
    let rows = wait_records(&rig, "the first turn to finish and settle", |rows| {
        rows.iter().any(|r| matches!(r, Record::RunEnd(end) if end.run_id == run && end.reason == RunFinishReason::Completed))
            && rows.iter().any(|r| matches!(r, Record::Billed(bill) if bill.run_id == run))
    }).await;
    let before = requests.load(Ordering::SeqCst);
    assert_eq!(before, 2);
    let child = || {
        let pids = broca_children(rig.daemon.id().unwrap());
        (pids.len() == 1).then(|| pids[0])
    };
    let old = child().unwrap();
    let marker = rig.state_root().join(name);
    assert!(!marker.try_exists().unwrap());
    std::fs::write(&marker, evidence).unwrap();
    rig.restart().await;
    let stopped = broca_test_support::wait_until("a blocked, registered replacement", || async {
        let pid = child()
            .filter(|p| *p != old)
            .ok_or_else(|| "waiting for the next process".to_string())?;
        let conn = SubcConnection::connect(&rig.connection_file)
            .await
            .map_err(|e| format!("{e:?}"))?;
        let health = conn
            .supervisor_health_probe("broca")
            .await
            .map_err(|e| format!("{e:?}"))?;
        if health.status == HealthStatus::Degraded
            && health.detail.as_deref().is_some_and(|s| {
                s.starts_with("starting:") || s == "waiting for the daemon's settings"
            })
        {
            return Err(format!("still starting: {health:?}"));
        }
        assert_eq!(
            health.status,
            HealthStatus::Failing,
            "the first answer must not authorize the restore: {health:?}"
        );
        assert_eq!(health.detail.as_deref(), Some("restore_unfinished"));
        Ok(pid)
    })
    .await;
    let conn = SubcConnection::connect(&rig.connection_file).await.unwrap();
    let bind = broca_protocol::BindIdentity::new(rig.dir.join("project"), "runner", "restart-run");
    for _ in 0..8 {
        sleep(Duration::from_millis(1050)).await;
        let health = conn.supervisor_health_probe("broca").await.unwrap();
        assert_eq!(health.status, HealthStatus::Failing);
        assert_eq!(health.detail.as_deref(), Some("restore_unfinished"));
        assert_eq!(child(), Some(stopped), "{}", rig.restart_diagnostics());
        let refusal = conn
            .route_open_management("broca", &bind)
            .await
            .expect_err("a blocked restore accepted a chat");
        assert_eq!(refusal.code(), Some("restore_unfinished"));
    }
    assert_eq!(std::fs::read(&marker).unwrap(), evidence);
    let opts = cortexkit_doctor::runner::Options::new()
        .with_data_home(rig.dir.join("runtime/data-home"))
        .with_config_home(rig.dir.join("config"));
    let program = broca_test_support::ckdev_binary(
        env!("CARGO_BIN_EXE_ck-broca"),
        broca_test_support::scratch_root(),
    );
    for mode in [cortexkit_doctor::Mode::Quick, cortexkit_doctor::Mode::Full] {
        let report = cortexkit_doctor::runner::check(&program, mode, &opts).unwrap();
        let state: Vec<_> = report
            .findings()
            .iter()
            .filter(|f| f.id().as_str().starts_with("state."))
            .collect();
        assert_eq!(state.len(), 1, "{state:?}");
        assert_eq!(state[0].id().as_str(), "state.restore_unfinished");
        assert!(state[0].summary().contains("ck restore"));
        assert!(!state[0].summary().contains("rr_synthetic"));
        assert_eq!(std::fs::read(&marker).unwrap(), evidence);
    }
    assert_eq!(requests.load(Ordering::SeqCst), before);
    assert_eq!(
        rig.session_records("runner", "restart-run").await.unwrap(),
        rows
    );
    // The test added only this marker. No chat folders were swapped and no journal was created.
    std::fs::remove_file(&marker).unwrap();
    rig.restart().await;
    broca_test_support::wait_until("the next process", || async {
        child()
            .filter(|p| *p != stopped)
            .ok_or_else(|| "still blocked".to_string())
    })
    .await;
    let _client = rig.client().await;
    assert_eq!(start_keyed_run(&rig, None).await, run);
    assert_eq!(requests.load(Ordering::SeqCst), before);
}

fn client_deadline_diagnostics(rig: &mut Rig, client: &mut Child, session: &str) -> String {
    let mut output = String::new();
    super::session_client::append_process_status(&mut output, "broca-session", client);
    output.push_str(&super::session_client::daemon_diagnostics(
        &rig.dir,
        session,
        &mut rig.daemon,
    ));
    eprintln!("{output}");
    output
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_sigterm_during_a_tool_call_lets_it_finish_and_the_run_continues_after_the_restart() {
    stop_during_tool_lets_the_call_finish_and_the_run_continue().await;
}

#[cfg(windows)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_operator_drain_during_a_tool_call_lets_it_finish_and_the_run_continues_after_the_restart(
) {
    stop_during_tool_lets_the_call_finish_and_the_run_continue().await;
}

/// A stop while a tool call runs, on a run whose send named no restart policy: the call
/// finishes and its result is recorded, the run pauses for the restart at its next boundary
/// instead of starting a model step, and the replacement continues it to its end. The call is
/// never sent again, and the run never ends `Interrupted` or `Cancelled`.
async fn stop_during_tool_lets_the_call_finish_and_the_run_continue() {
    let requests = Arc::new(AtomicUsize::new(0));
    let model_url = serve_model(Arc::clone(&requests)).await;
    let Some(mut rig) = Rig::start(&model_url).await else {
        return;
    };
    let project_root = rig.dir.join("project");
    std::fs::create_dir_all(&project_root).unwrap();
    let session = "graceful-stop";
    let tools = serde_json::json!([{
        "name": "slow",
        "description": "Takes a while.",
        "input_schema": {"type": "object"}
    }])
    .to_string();
    // The client only starts the run; its own fate once broca stops does not matter here.
    let mut command = Command::new(env!("CARGO_BIN_EXE_broca-session"));
    command
        .arg("--subc")
        .arg(&rig.connection_file)
        .arg("--project-root")
        .arg(&project_root)
        .arg("--session")
        .arg(session);
    let mut client = super::session_client::client_args(
        &mut command,
        &[
            "run",
            "--prompt",
            "Run the slow tool.",
            "--model",
            "mock/mock-model",
            "--tools",
            &tools,
        ],
    )
    // A child's output bypasses the test harness's capture, so inheriting it would
    // interleave raw client lines with the harness's own result lines.
    .stdout(Stdio::null())
    .stderr(Stdio::null())
    .kill_on_drop(true)
    .spawn()
    .expect("spawn broca-session");

    let deadline = Instant::now() + Duration::from_secs(30);
    while !rig.stub_holds_the_call() {
        assert!(
            Instant::now() < deadline,
            "the run never reached its tool call\n{}",
            client_deadline_diagnostics(&mut rig, &mut client, session)
        );
        sleep(Duration::from_millis(25)).await;
    }

    #[cfg(unix)]
    {
        let daemon_pid = rig.daemon.id().expect("daemon pid");
        let broca = broca_children(daemon_pid);
        assert_eq!(broca.len(), 1, "one supervised ck-broca: {broca:?}");
        let status = std::process::Command::new("kill")
            .args(["-TERM", &broca[0].to_string()])
            .status()
            .expect("run kill");
        assert!(status.success(), "kill -TERM {} failed", broca[0]);
    }
    #[cfg(windows)]
    rig.restart().await;

    let deadline = Instant::now() + Duration::from_secs(45);
    let records = loop {
        if let Some(records) = rig.session_records("broca", session).await {
            if records
                .iter()
                .any(|record| matches!(record, Record::RunEnd(_)))
            {
                break records;
            }
        }
        assert!(
            Instant::now() < deadline,
            "the stopped run never ended after the restart: {:?}\n{}",
            rig.session_records("broca", session).await,
            client_deadline_diagnostics(&mut rig, &mut client, session)
        );
        sleep(Duration::from_millis(50)).await;
    };

    let results: Vec<(CallOutcome, bool)> = records
        .iter()
        .filter_map(|record| match record {
            Record::ToolOutcome(outcome) => Some((outcome.outcome, outcome.is_error)),
            _ => None,
        })
        .collect();
    assert_eq!(
        results,
        vec![(CallOutcome::Completed, false)],
        "the call in flight finished once and its result was recorded; nothing is outcome_unknown"
    );
    let pause = records
        .iter()
        .position(|record| {
            matches!(record, Record::Pause(pause) if pause.reason == broca_protocol::PauseReason::Restart)
        })
        .expect("the stop pauses the run for the restart");
    assert!(
        !records[..pause]
            .iter()
            .skip_while(|record| !matches!(record, Record::ToolOutcome(_)))
            .any(|record| matches!(record, Record::StepStart(_))),
        "no model step starts between the call's result and the pause"
    );
    assert_eq!(
        records
            .iter()
            .filter(|record| matches!(record, Record::StepStart(_)))
            .count(),
        2,
        "the tool step, then the step the replacement sends"
    );
    assert_eq!(
        requests.load(Ordering::SeqCst),
        2,
        "the replacement asks the model once more"
    );
    let terminals: Vec<RunFinishReason> = records
        .iter()
        .filter_map(|record| match record {
            Record::RunEnd(end) => Some(end.reason),
            _ => None,
        })
        .collect();
    assert_eq!(
        terminals,
        vec![RunFinishReason::Completed],
        "one Completed terminal, never Interrupted or Cancelled"
    );
}

async fn start_keyed_run(rig: &Rig, policy: Option<&str>) -> String {
    let project = rig.dir.join("project");
    std::fs::create_dir_all(&project).unwrap();
    let key = broca_protocol::BindIdentity::new(&project, "runner", "restart-run");
    let conn = broca_subc::SubcConnection::connect(&rig.connection_file)
        .await
        .unwrap();
    let route = conn.route_open_management("broca", &key).await.unwrap();
    let mut params = serde_json::json!({
        "prompt": "Run the slow tool.", "send_id": "restart-send",
        "model": {"provider":"mock", "model":"mock-model"},
        "tools": [{"name":"slow", "description":"Takes a while.", "input_schema":{"type":"object"}}]
    });
    if let Some(policy) = policy {
        params["on_restart"] = serde_json::json!(policy);
    }
    let reply = conn
        .route_request_raw_with_deadline(
            &route,
            serde_json::to_vec(&serde_json::json!({"method":"session.send", "params":params}))
                .unwrap(),
            super::send_reply::SEND_REPLY_DEADLINE,
        )
        .await
        .unwrap();
    let reply: serde_json::Value = serde_json::from_slice(&reply).unwrap();
    reply["result"]["run_id"].as_str().unwrap().to_owned()
}

async fn wait_records(
    rig: &Rig,
    description: &str,
    predicate: impl Fn(&[Record]) -> bool,
) -> Vec<Record> {
    let deadline = Instant::now() + Duration::from_secs(45);
    loop {
        let records = rig.session_records("runner", "restart-run").await;
        rig.observe_wait(format!(
            "waiting for {description}; last records: {records:?}"
        ));
        if let Some(records) = records {
            if predicate(&records) {
                return records;
            }
        }
        assert!(
            Instant::now() < deadline,
            "the session did not reach {description}: {:?}",
            rig.session_records("runner", "restart-run").await
        );
        sleep(Duration::from_millis(25)).await;
    }
}

#[cfg(unix)]
async fn signal_during_tool(rig: &Rig, signal: &str) {
    rig.wait_for_tool().await;
    let children = broca_children(rig.daemon.id().unwrap());
    assert_eq!(children.len(), 1);
    assert!(std::process::Command::new("kill")
        .args([signal, &children[0].to_string()])
        .status()
        .unwrap()
        .success());
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn spend_check_switched_off_does_not_consume_or_save_a_snapshot() {
    async fn control(rig: &Rig, args: &[&str]) {
        let output = broca_test_support::wait_for(
            "spending restart control",
            Command::new(&rig.ck_cli)
                .env_remove("BROCA_STATE_ROOT")
                .env("XDG_CONFIG_HOME", rig.dir.join("config"))
                .env("XDG_RUNTIME_DIR", rig.connection_file.parent().unwrap())
                .env("XDG_DATA_HOME", rig.dir.join("runtime/data-home"))
                .args(args)
                .kill_on_drop(true)
                .output(),
            || rig.restart_diagnostics(),
        )
        .await
        .unwrap();
        assert!(output.status.success(), "{args:?} failed: {output:?}");
    }

    let calls = Arc::new(AtomicUsize::new(0));
    let url = serve_model(calls.clone()).await;
    let Some(rig) = Rig::start(&url).await else {
        return;
    };
    let snapshot = rig.state_root().join("model-spending-v1.json");
    assert!(!snapshot.try_exists().unwrap());
    let stop = ["module", "stop", "broca", "--wait"];
    let start = ["module", "start", "broca"];
    control(&rig, &stop).await;
    assert!(!snapshot.try_exists().unwrap());
    // A snapshot left by another version is not consumed or overwritten by this reader.
    let previous = b"an existing snapshot";
    std::fs::write(&snapshot, previous).unwrap();
    control(&rig, &start).await;
    assert!(rig.wait_for_module_live().await);
    assert_eq!(std::fs::read(&snapshot).unwrap(), previous);
    control(&rig, &stop).await;
    assert_eq!(std::fs::read(&snapshot).unwrap(), previous);
    assert_eq!(calls.load(Ordering::SeqCst), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn idle_module_restart_declares_busy_gauges_and_ends_drain_early() {
    let url = serve_model(Arc::new(AtomicUsize::new(0))).await;
    let Some(rig) = Rig::start(&url).await else {
        return;
    };
    let conn = broca_subc::SubcConnection::connect(&rig.connection_file)
        .await
        .unwrap();
    let entries = conn.catalog_list().await.unwrap();
    let entry = entries.iter().find(|e| e.module_id == "broca").unwrap();
    let busy = entry
        .self_signals
        .as_ref()
        .unwrap()
        .iter()
        .filter(|signal| signal.kind == subc_protocol::manifest::SelfSignalKind::Busy)
        .collect::<Vec<_>>();
    assert_eq!(
        busy.len(),
        1,
        "the daemon must see broca's busy declaration"
    );
    assert_eq!(busy[0].name, "runs_in_flight");
    assert_eq!(
        busy[0].anchored_to,
        subc_protocol::manifest::SignalAnchor::HealthGauges {
            gauges: vec![
                "runs_in_flight".into(),
                "opening".into(),
                "closing".into(),
                "system_one_batches_in_flight".into(),
            ],
        }
    );
    let metrics = rig.health().await;
    assert_eq!(
        metrics["provider_held"]["withdrawals"]["scope_gone"], 0,
        "a healthy idle daemon has no withdrawals refused by an ended scope"
    );
    for gauge in [
        "runs_in_flight",
        "opening",
        "closing",
        "system_one_batches_in_flight",
    ] {
        assert_eq!(metrics[gauge], 0, "idle gauge {gauge}");
    }
    // Keep the drain ceiling beyond the shared hang guard: only quiescence can replace this
    // idle instance before the guard fires. Check the daemon's verdict after that observable
    // effect, rather than waiting for a verdict that a coalesced restart never emits.
    let drain = Duration::from_secs(120);
    let earlier = rig.restart_with_drain(drain).await;
    rig.wait_for_replacement(&metrics["launch_id"]).await;
    let (drained, line) = rig
        .restart_drain_verdict(earlier)
        .unwrap_or_else(|message| panic!("{message}"));
    assert!(
        drained,
        "the daemon must end an idle broca's restart drain by quiescence, not at its \
         {drain:?} ceiling: {line}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn module_restart_during_long_tool_pauses_with_idle_gauge_before_goodbye() {
    let requests = Arc::new(AtomicUsize::new(0));
    let url = serve_recording_model(
        requests.clone(),
        Arc::new(std::sync::Mutex::new(Vec::new())),
        15000,
    )
    .await;
    let Some(rig) = Rig::start(&url).await else {
        return;
    };
    let run_id = start_keyed_run(&rig, Some("resume")).await;
    rig.wait_for_tool().await;
    let active = rig.health().await;
    assert_eq!(
        active["runs_in_flight"], 1,
        "the tool in flight must hold the drain"
    );
    assert_eq!(active["opening"], 0);
    assert_eq!(active["closing"], 0);
    // Leave the daemon time to observe the tool boundary without reaching its drain ceiling.
    // The shared hang guard bounds replacement; the daemon's verdict proves quiescence.
    let drain = Duration::from_secs(120);
    let earlier = rig.restart_with_drain(drain).await;
    let records = wait_records(&rig, "restart-run terminal or pause", |records| {
        records
            .iter()
            .any(|r| matches!(r, Record::Pause(_) | Record::RunEnd(_)))
    })
    .await;
    assert!(
        records.iter().any(|r| matches!(
            r,
            Record::Pause(pause) if pause.reason == broca_protocol::PauseReason::Restart
        )),
        "the drain must pause at the boundary, not complete or interrupt: {records:?}"
    );
    assert!(
        records.iter().any(|r| matches!(
            r,
            Record::ToolOutcome(outcome) if outcome.outcome == CallOutcome::Completed
        )),
        "no early seal of the long tool"
    );
    // During a drain the daemon refuses ordinary client health probes, so the test can't read
    // broca's gauge directly. The daemon itself still reads it, and ends the drain by
    // quiescence only once the paused run has stopped counting as busy.
    // The long tool must finish before the run pauses and the drain can end, which on a loaded
    // runner can outlast the shared hang guard. Wait past the drain ceiling instead, so the
    // verdict below distinguishes a slow quiescent drain from one held to its ceiling.
    rig.wait_for_replacement_within(&active["launch_id"], drain + Duration::from_secs(30))
        .await;
    let (drained, line) = rig
        .restart_drain_verdict(earlier)
        .unwrap_or_else(|message| panic!("{message}"));
    assert!(
        drained,
        "restart-paused work must let the daemon end the drain by quiescence, not at its \
         {drain:?} ceiling: {line}"
    );
    let records = wait_records(&rig, "resumed run completion", |records| {
        records.iter().any(|r| {
            matches!(
                r,
                Record::RunEnd(end) if end.reason == RunFinishReason::Completed
            )
        })
    })
    .await;
    assert_eq!(
        records
            .iter()
            .filter(|r| matches!(r, Record::RunStart(_)))
            .count(),
        1
    );
    assert!(records.iter().any(|r| matches!(r, Record::Resumed(_))));
    assert!(records.iter().any(|r| matches!(r,
        Record::RunStart(start) if start.run_id == run_id)));
    assert!(!records.iter().any(|r| matches!(
        r,
        Record::RunEnd(end) if end.reason == RunFinishReason::Interrupted
    )));
    assert_eq!(requests.load(Ordering::SeqCst), 2);
}

/// A module restart while a long tool runs, on a run whose send named no restart policy: the
/// tool finishes within the drain, the run pauses for the restart at the boundary, and the
/// replacement continues it to its end, as a run naming `resume` is continued.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn module_restart_without_a_policy_finishes_long_tool_and_continues_after_the_restart() {
    let requests = Arc::new(AtomicUsize::new(0));
    let url = serve_recording_model(
        requests.clone(),
        Arc::new(std::sync::Mutex::new(Vec::new())),
        15000,
    )
    .await;
    let Some(rig) = Rig::start(&url).await else {
        return;
    };
    start_keyed_run(&rig, None).await;
    rig.wait_for_tool().await;
    rig.restart().await;
    let records = wait_records(&rig, "restart pause at the tool boundary", |records| {
        records
            .iter()
            .any(|r| matches!(r, Record::Pause(_) | Record::RunEnd(_)))
    })
    .await;
    assert!(
        records.iter().any(|r| matches!(
            r,
            Record::Pause(pause) if pause.reason == broca_protocol::PauseReason::Restart
        )),
        "the drain must pause at the boundary, not interrupt: {records:?}"
    );
    let records = wait_records(&rig, "continued run completion", |records| {
        records
            .iter()
            .any(|r| matches!(r, Record::RunEnd(end) if end.reason == RunFinishReason::Completed))
    })
    .await;
    assert_eq!(
        records
            .iter()
            .filter(|r| matches!(
                r,
                Record::ToolOutcome(outcome) if outcome.outcome == CallOutcome::Completed
            ))
            .count(),
        1,
        "the tool ran once"
    );
    assert!(!records.iter().any(|r| matches!(
        r,
        Record::RunEnd(end) if end.reason == RunFinishReason::Interrupted
    )));
    assert_eq!(requests.load(Ordering::SeqCst), 2);
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn restart_resume_continues_same_episode_and_request_bytes() {
    planned_resume_continues_same_episode_and_request_bytes().await;
}

#[cfg(windows)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn operator_drain_resume_continues_same_episode_and_request_bytes() {
    planned_resume_continues_same_episode_and_request_bytes().await;
}

async fn planned_resume_continues_same_episode_and_request_bytes() {
    let bodies = Arc::new(std::sync::Mutex::new(Vec::new()));
    let requests = Arc::new(AtomicUsize::new(0));
    let url = serve_recording_model(requests.clone(), bodies.clone(), 3000).await;
    let Some(rig) = Rig::start(&url).await else {
        return;
    };
    let run_id = start_keyed_run(&rig, Some("resume")).await;
    #[cfg(unix)]
    signal_during_tool(&rig, "-TERM").await;
    #[cfg(windows)]
    {
        rig.wait_for_tool().await;
        rig.restart().await;
    }
    let records = wait_records(&rig, "resumed run completion", |records| {
        records.iter().any(|record| {
            matches!(
                record,
                Record::RunEnd(end) if end.reason == RunFinishReason::Completed
            )
        })
    })
    .await;
    let starts = records
        .iter()
        .filter_map(|record| match record {
            Record::RunStart(start) => Some((
                start.run_id.clone(),
                start.send_id.clone(),
                serde_json::from_value::<Option<broca_protocol::request::OnRestart>>(
                    serde_json::to_value(&start.on_restart).unwrap(),
                )
                .unwrap(),
            )),
            _ => None,
        })
        .collect::<Vec<_>>();
    assert_eq!(
        starts,
        vec![(
            run_id,
            Some("restart-send".into()),
            Some(broca_protocol::request::OnRestart::Resume)
        )]
    );
    let pause = records
        .iter()
        .position(|record| {
            matches!(
                record,
                Record::Pause(pause) if pause.reason == broca_protocol::PauseReason::Restart
            )
        })
        .expect("graceful boundary must pause, not interrupt");
    let resume = records
        .iter()
        .position(|record| matches!(record, Record::Resumed(_)))
        .expect("boot must resume");
    let next_step = records
        .iter()
        .rposition(|record| matches!(record, Record::StepStart(_)))
        .unwrap();
    assert!(pause < resume && resume < next_step);
    assert!(!records.iter().any(|record| matches!(
        record,
        Record::RunEnd(end) if end.reason == RunFinishReason::Interrupted
    )));
    assert_eq!(requests.load(Ordering::SeqCst), 2);

    let control_bodies = Arc::new(std::sync::Mutex::new(Vec::new()));
    let control_requests = Arc::new(AtomicUsize::new(0));
    let control_url =
        serve_recording_model(control_requests.clone(), control_bodies.clone(), 3000).await;
    let control = Rig::start(&control_url).await.unwrap();
    start_keyed_run(&control, Some("resume")).await;
    wait_records(&control, "uninterrupted control completion", |records| {
        records.iter().any(|record| {
            matches!(
                record,
                Record::RunEnd(end) if end.reason == RunFinishReason::Completed
            )
        })
    })
    .await;
    assert_eq!(
        bodies.lock().unwrap()[1],
        control_bodies.lock().unwrap()[1],
        "resumed request must match uninterrupted control byte for byte"
    );
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn explicit_interrupt_policy_pauses_and_continues_after_the_restart() {
    planned_explicit_interrupt_pauses_and_continues().await;
}

#[cfg(windows)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn operator_drain_explicit_interrupt_policy_pauses_and_continues_after_the_restart() {
    planned_explicit_interrupt_pauses_and_continues().await;
}

/// A send naming `on_restart: "interrupt"` is still accepted, and its run is frozen with that
/// policy, but the policy no longer ends it at a restart: the run pauses at the tool boundary
/// and the replacement continues it to its end.
async fn planned_explicit_interrupt_pauses_and_continues() {
    let requests = Arc::new(AtomicUsize::new(0));
    let url = serve_model(requests.clone()).await;
    let Some(rig) = Rig::start(&url).await else {
        return;
    };
    start_keyed_run(&rig, Some("interrupt")).await;
    #[cfg(unix)]
    signal_during_tool(&rig, "-TERM").await;
    #[cfg(windows)]
    {
        rig.wait_for_tool().await;
        rig.restart().await;
    }
    let records = wait_records(&rig, "continued run completion", |records| {
        records
            .iter()
            .any(|record| matches!(record, Record::RunEnd(_)))
    })
    .await;
    assert!(
        matches!(last_end(&records), Some(end) if end.reason == RunFinishReason::Completed),
        "{records:?}"
    );
    assert!(records.iter().any(|record| matches!(
        record,
        Record::Pause(pause) if pause.reason == broca_protocol::PauseReason::Restart
    )));
    assert!(records.iter().any(|record| matches!(
        record,
        Record::RunStart(start) if serde_json::from_value::<Option<broca_protocol::request::OnRestart>>(
            serde_json::to_value(&start.on_restart).unwrap()
        ).unwrap() == Some(broca_protocol::request::OnRestart::Interrupt)
    )));
    assert_eq!(requests.load(Ordering::SeqCst), 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn resume_policy_with_tool_past_drain_is_interrupted_unknown_never_paused() {
    let url = serve_recording_model(
        Arc::new(AtomicUsize::new(0)),
        Arc::new(std::sync::Mutex::new(Vec::new())),
        60000,
    )
    .await;
    let Some(rig) = Rig::start(&url).await else {
        return;
    };
    start_keyed_run(&rig, Some("resume")).await;
    #[cfg(unix)]
    signal_during_tool(&rig, "-TERM").await;
    #[cfg(windows)]
    {
        rig.wait_for_tool().await;
        rig.restart_with_drain(Duration::ZERO).await;
    }
    let records = wait_records(&rig, "interrupted run with unresolved tool", |records| {
        records
            .iter()
            .any(|record| matches!(record, Record::RunEnd(_)))
    })
    .await;
    assert!(
        records.iter().any(|record| matches!(
            record,
            Record::ToolOutcome(outcome) if outcome.outcome == CallOutcome::Unknown
        )),
        "{records:?}"
    );
    let sent = records
        .iter()
        .filter(|r| matches!(r, Record::ToolIntent(_)));
    assert_eq!(sent.count(), 1, "the call is never sent again: {records:?}");
    let paused = records.iter().any(|r| matches!(r, Record::Pause(_)));
    match last_end(&records).map(|end| end.reason) {
        Some(RunFinishReason::Interrupted) => assert!(!paused, "{records:?}"),
        // Windows has no signal: the daemon closes the connection and kills broca milliseconds
        // later. When broca still stored that the call's outcome is unknown, the model has its
        // answer and the run goes on after the restart.
        Some(RunFinishReason::Completed) if cfg!(windows) => assert!(paused, "{records:?}"),
        _ => panic!("{records:?}"),
    }
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sigkill_with_resume_policy_still_seals_crash_orphan() {
    process_cut_with_resume_policy_still_seals_crash_orphan().await;
}

#[cfg(windows)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn force_stop_with_resume_policy_still_seals_crash_orphan() {
    process_cut_with_resume_policy_still_seals_crash_orphan().await;
}

async fn process_cut_with_resume_policy_still_seals_crash_orphan() {
    let url = serve_model(Arc::new(AtomicUsize::new(0))).await;
    let Some(rig) = Rig::start(&url).await else {
        return;
    };
    let run_id = start_keyed_run(&rig, Some("resume")).await;
    let launch = rig.health().await["launch_id"].clone();
    #[cfg(unix)]
    signal_during_tool(&rig, "-KILL").await;
    #[cfg(windows)]
    {
        rig.wait_for_tool().await;
        rig.force_stop_broca();
    }
    rig.wait_for_replacement(&launch).await;
    let records = wait_records(&rig, "crash-orphan terminal", |records| {
        records
            .iter()
            .any(|record| matches!(record, Record::RunEnd(_)))
    })
    .await;
    assert!(matches!(
        last_end(&records),
        Some(end) if end.reason == RunFinishReason::Interrupted
    ));
    assert!(!records
        .iter()
        .any(|record| matches!(record, Record::Pause(_))));

    let client = rig.client().await;
    let status = client.run_status(&run_id).await.unwrap();
    let value = serde_json::to_value(&status).unwrap();
    assert_eq!(value["state"], "interrupted");
    assert_eq!(value["reason"], "runner_crash");
    assert_eq!(value["usage"]["steps"], 1);
    assert_eq!(value["usage"]["unreported_steps"], 1);
    assert_eq!(value["error"]["class"], "transient");
    assert_eq!(
        value["error"]["provider_code"],
        "previous_process_ended_unsealed"
    );
    assert_eq!(value["error"]["message"], "the previous broca process ended without sealing this run: host crash, kill, or power loss");

    // Pin only a reply from the real restarted module, never a test-built response.
    let bytes = serde_json::to_vec(&status).unwrap();
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../broca-wire/tests/golden/run_status.crash_orphan.json");
    if std::env::var_os("BROCA_UPDATE_GOLDEN").is_some() {
        std::fs::write(&path, &bytes).unwrap();
    }
    let golden =
        std::fs::read(&path).expect("generate the crash-orphan golden through the real serve path");
    assert_eq!(bytes, golden);

    let mut stream = client
        .subscribe(broca_module::SubscribeFrom::Start)
        .await
        .unwrap();
    broca_test_support::event_timeout(
        "crash-orphan terminal subscription replay",
        async {
            let mut diagnostic = None;
            while let Some(body) = stream.next().await.unwrap() {
                let event = broca_wire::decode_subscribe_event(&body).unwrap();
                if let broca_wire::SubscribeEvent::Control { unit, .. } = event {
                    match unit {
                        broca_protocol::ControlUnit::Error { error, .. } => {
                            diagnostic = Some(serde_json::to_value(error).unwrap());
                        }
                        broca_protocol::ControlUnit::RunFinished { reason, .. } => {
                            assert_eq!(reason, RunFinishReason::Interrupted);
                            assert_eq!(diagnostic.as_ref(), Some(&value["error"]));
                            return;
                        }
                        _ => {}
                    }
                }
            }
            panic!("subscription ended without the interrupted terminal");
        },
        || format!("state root={}", rig.state_root().display()),
    )
    .await
    .expect("crash-orphan terminal replay timed out");

    let db = rusqlite::Connection::open(rig.state_root().join("run-index.db")).unwrap();
    let facts: Vec<Value> =
        broca_test_support::wait_until("crash-orphan export facts persisted", || async {
            let mut stmt = db
                .prepare("SELECT segment_json FROM export_facts WHERE run_id = ?1")
                .unwrap();
            // The run's segment facts; its per-request `model_attempt` facts are left out.
            let facts: Vec<Value> = stmt
                .query_map([&run_id], |row| row.get::<_, String>(0))
                .unwrap()
                .map(|row| serde_json::from_str::<Value>(&row.unwrap()).unwrap())
                .filter(|fact| fact["kind"].is_null())
                .collect();
            if !facts.is_empty() {
                return Ok(facts);
            }
            Err(format!("run_id={run_id}, export_facts={}", facts.len()))
        })
        .await;
    assert_eq!(facts.len(), 1);
    assert_eq!(facts[0]["terminal_reason"], "interrupted");
    assert!(
        facts[0].get("error").is_none(),
        "export facts carry reasons, not interruption diagnostics"
    );
}

async fn interrupt_reference_reply(rig: &Rig, run_id: &str, method: &str) -> Value {
    let connection = broca_subc::SubcConnection::connect(&rig.connection_file)
        .await
        .unwrap();
    let key = broca_protocol::BindIdentity::new(rig.dir.join("project"), "runner", "restart-run");
    let route = connection
        .route_open_management("broca", &key)
        .await
        .unwrap();
    let reply = connection
        .route_request(
            &route,
            serde_json::to_vec(&serde_json::json!({"method":method,"params":{"run_id":run_id}}))
                .unwrap(),
        )
        .await
        .unwrap();
    assert!(reply.get("error").is_none(), "{reply}");
    let mut result = reply["result"].clone();
    if result.get("run_id").is_some() {
        result["run_id"] = serde_json::json!("@RUN_ID@");
    }
    result
}

/// A run's interrupt reason survives a later kill, and the serve replies are pinned. A planned
/// stop gives `runner_shutdown` only to a run whose dispatched call is still running when the
/// module seals it (here a tool that outlasts a zero-length drain); a run whose call finishes
/// in time pauses for the restart and continues instead. A kill during the call gives
/// `runner_crash`. Either way the call's outcome is unknown and named as indeterminate.
///
/// Windows runs only the kill arm. The planned stop that seals `runner_shutdown` is a SIGTERM
/// to broca, and Windows has none; the daemon's restart is no substitute. With a zero drain
/// budget the daemon kills broca right after GOODBYE, before it seals, so the run reads
/// `runner_crash`; any non-zero budget is an accepting drain, where the run pauses for the
/// restart and continues.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn interrupt_reasons_survive_real_kill_cuts_and_pin_serve_replies() {
    let arms: &[bool] = if cfg!(windows) {
        &[false]
    } else {
        &[true, false]
    };
    for &planned in arms {
        let url = serve_recording_model(
            Arc::new(AtomicUsize::new(0)),
            Arc::new(std::sync::Mutex::new(Vec::new())),
            if planned { 60000 } else { 3000 },
        )
        .await;
        let Some(rig) = Rig::start(&url).await else {
            return;
        };
        let run_id = start_keyed_run(&rig, None).await;
        rig.wait_for_tool().await;
        let launch = rig.health().await["launch_id"].clone();
        if planned {
            #[cfg(unix)]
            signal_during_tool(&rig, "-TERM").await;
        } else {
            #[cfg(unix)]
            signal_during_tool(&rig, "-KILL").await;
            #[cfg(windows)]
            rig.force_stop_broca();
        }
        rig.wait_for_replacement(&launch).await;
        let expected = if planned {
            "runner_shutdown"
        } else {
            "runner_crash"
        };
        let records = wait_records(&rig, "planned-shutdown or crash terminal", |records| {
            records
                .iter()
                .any(|record| matches!(record, Record::RunEnd(_)))
        })
        .await;
        assert!(
            matches!(last_end(&records), Some(end) if end.interrupt_reason.as_deref() == Some(expected)),
            "planned={planned}, expected {expected}, last run end: {:?}",
            last_end(&records)
        );
        let before = format!("{:?}", last_end(&records).unwrap());
        // Cut after the terminal's sync, then boot again: recovery must not overwrite its cause.
        let launch = rig.health().await["launch_id"].clone();
        #[cfg(unix)]
        {
            let children = broca_children(rig.daemon.id().unwrap());
            assert_eq!(children.len(), 1);
            assert!(std::process::Command::new("kill")
                .args(["-KILL", &children[0].to_string()])
                .status()
                .unwrap()
                .success());
        }
        #[cfg(windows)]
        rig.force_stop_broca();
        rig.wait_for_replacement(&launch).await;
        let after = wait_records(&rig, "durable terminal after second kill", |records| {
            records
                .iter()
                .any(|record| matches!(record, Record::RunEnd(_)))
        })
        .await;
        assert_eq!(format!("{:?}", last_end(&after).unwrap()), before);
        for method in ["run.status", "run.result"] {
            let value = interrupt_reference_reply(&rig, &run_id, method).await;
            assert_eq!(value["state"], "interrupted");
            assert_eq!(value["reason"], expected);
            assert!(value.get("directives").is_none());
            let bytes = serde_json::to_vec(&value).unwrap();
            let path = Path::new(env!("CARGO_MANIFEST_DIR")).join(format!(
                "../broca-wire/tests/golden/{}.{}.json",
                method.replace('.', "_"),
                expected
            ));
            if std::env::var_os("BROCA_UPDATE_GOLDEN").is_some() {
                std::fs::write(&path, &bytes).unwrap();
            }
            assert_eq!(
                bytes,
                std::fs::read(&path)
                    .expect("capture interrupt reference replies through the real serve path")
            );
        }
    }
}

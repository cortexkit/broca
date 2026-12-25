//! broca under the real daemon's settings gate: broca takes its settings from the daemon's view
//! of `<config home>/cortexkit/broca.jsonc` and never copies, rewrites or saves a settings file,
//! nor reads the former `<config home>/cortexkit/broca/broca.jsonc`.
//!
//! It needs a `ck-subc` built with subc's `test-support` feature, named by `SUBC_GATE_CORE_BIN`:
//! that build lets `SUBC_TEST_CONFIG_GATE=1` turn the gate on with an isolated config store, never
//! the operator's. The rig ck-subc the other suites use is built without it, so under them broca
//! reads its file as under any daemon that doesn't manage its settings. CI's fixtures don't build
//! that daemon, so the test is required only where `BROCA_REQUIRE_SUBC_GATE` is set (the native
//! release suites), not by `BROCA_REQUIRE_SUBC` alone.
use std::path::{Path, PathBuf};
use std::time::Duration;

use tokio::process::Child;
use tokio::time::{sleep, Instant};

struct Rig {
    child: Child,
    dir: PathBuf,
    connection_file: PathBuf,
    config_home: PathBuf,
    data_home: PathBuf,
}

impl Drop for Rig {
    fn drop(&mut self) {
        broca_test_support::kill_and_reap_tree(&mut self.child);
        broca_test_support::dump_rig_process_logs_on_failure(&self.dir, "daemon");
        broca_test_support::remove_rig_dir(&self.dir);
    }
}

impl Rig {
    /// Starts the gated daemon with broca enabled. `service_file` is written at the service's
    /// settings path and `former_file` at broca's former folder, when given.
    /// `None` when no gate build of the daemon is named and the run doesn't require one.
    async fn start(
        name: &str,
        service_file: Option<&[u8]>,
        former_file: Option<&[u8]>,
    ) -> Option<Self> {
        let Some(subc_core) = std::env::var_os("SUBC_GATE_CORE_BIN").map(PathBuf::from) else {
            assert!(
                std::env::var_os("BROCA_REQUIRE_SUBC_GATE").is_none(),
                "settings_gate_real_daemon: SUBC_GATE_CORE_BIN is unset, but this run is \
                 REQUIRED by BROCA_REQUIRE_SUBC_GATE"
            );
            println!(
                "SKIP settings_gate_real_daemon: SUBC_GATE_CORE_BIN is unset. This reports \
                 `ok`; set BROCA_REQUIRE_SUBC_GATE=1 to make it a failure instead."
            );
            return None;
        };
        let subc_core =
            broca_test_support::ckdev_binary(&subc_core, broca_test_support::scratch_root());
        let dir = broca_test_support::scratch_root()
            .join(format!("broca-settings-gate-{name}-{}", std::process::id()));
        broca_test_support::remove_rig_dir(&dir);
        let config_home = dir.join("config");
        let runtime_dir = dir.join("runtime");
        let data_home = runtime_dir.join("data-home");
        std::fs::create_dir_all(config_home.join("cortexkit")).unwrap();
        std::fs::create_dir_all(&runtime_dir).unwrap();
        broca_test_support::save_verified_model_list(
            &data_home,
            &data_home.join("cortexkit/broca"),
        );
        if let Some(bytes) = service_file {
            std::fs::write(config_home.join("cortexkit/broca.jsonc"), bytes).unwrap();
        }
        if let Some(bytes) = former_file {
            let former = config_home.join("cortexkit/broca/broca.jsonc");
            std::fs::create_dir_all(former.parent().unwrap()).unwrap();
            std::fs::write(former, bytes).unwrap();
        }
        // No BROCA_CONFIG_PATH: broca must use the service's settings path.
        let config = serde_json::json!({
            "version": 1,
            "modules": {
                "broca": {
                    "program": broca_test_support::ckdev_binary(
                        env!("CARGO_BIN_EXE_ck-broca"),
                        broca_test_support::scratch_root(),
                    ),
                    "args": [],
                    "env": {"BROCA_PROVIDER_BASE_URL": "http://127.0.0.1:1/unused"},
                    "enabled": true
                }
            }
        });
        std::fs::write(
            config_home.join("cortexkit/subc.jsonc"),
            serde_json::to_vec_pretty(&config).unwrap(),
        )
        .unwrap();
        let connection_file = runtime_dir.join("subc-connection.json");
        let child = broca_test_support::tokio_rig_command(&subc_core, &dir, "daemon")
            .expect("create daemon log files")
            .arg("--config-store-root")
            .arg(dir.join("config-store"))
            .env("SUBC_TEST_CONFIG_GATE", "1")
            .env("XDG_CONFIG_HOME", &config_home)
            .env("XDG_RUNTIME_DIR", &runtime_dir)
            .env("XDG_DATA_HOME", &data_home)
            .env_remove("BROCA_STATE_ROOT")
            .env_remove("BROCA_CONFIG_PATH")
            .env("SUBC_PORT", "0")
            .env("SUBC_CGROUP_PLACEMENT", "disabled")
            .kill_on_drop(true)
            .spawn()
            .expect("spawn the gated daemon");
        let mut rig = Self {
            child,
            dir,
            connection_file,
            config_home,
            data_home,
        };
        broca_test_support::wait_for_daemon_ready(
            &mut rig.child,
            &rig.connection_file,
            &rig.dir,
            &rig.data_home,
            broca_subc::SubcConnection::connect,
        )
        .await;
        Some(rig)
    }

    /// Whether broca's management route opens within 30 s. broca stays unready, refusing it,
    /// until the daemon's settings view arrives and broca is built from it.
    async fn ready(&self) -> bool {
        let probe = broca_protocol::BindIdentity::new(&self.dir, "probe", "settings-gate");
        let deadline = Instant::now() + Duration::from_secs(30);
        while Instant::now() < deadline {
            if let Ok(conn) = broca_subc::SubcConnection::connect(&self.connection_file).await {
                if conn.route_open_management("broca", &probe).await.is_ok() {
                    return true;
                }
            }
            sleep(Duration::from_millis(100)).await;
        }
        false
    }

    fn logs(&self) -> String {
        let data_home = self.data_home.join("cortexkit");
        super::session_client::rig_log_diagnostics(&data_home, &data_home.join("broca"))
    }

    /// Sends one message to a fresh session and returns whether broca accepted and ran it.
    async fn send_succeeds(&self) -> (bool, String) {
        use broca_module_serve::client::{SendSpec, SessionClient};
        let identity = broca_protocol::BindIdentity::new(&self.dir, "probe", "after-gate");
        let conn = broca_subc::SubcConnection::connect(&self.connection_file)
            .await
            .expect("connect to the rig daemon");
        let client =
            SessionClient::bind_with_timeout(conn, "broca", identity, Duration::from_secs(20))
                .await
                .unwrap_or_else(|error| panic!("bind broca: {error:?}\n{}", self.logs()));
        let outcome = super::session_client::send(
            &client,
            SendSpec {
                prompt: "hi",
                system: None,
                provider: "mock",
                model: "mock-model",
                variant: None,
                service_tier: None,
                tools: None,
                send_id: None,
                max_output_tokens: None,
                cache: None,
                budget: None,
                auth: None,
                one_shot: None,
                context_management: None,
                session_class: None,
                plan: None,
            },
        )
        .await;
        (outcome.is_ok(), format!("{outcome:?}"))
    }
}

/// Every file under `dir` whose bytes are `bytes`.
fn files_holding(dir: &Path, bytes: &[u8]) -> Vec<PathBuf> {
    let mut found = Vec::new();
    let Ok(entries) = std::fs::read_dir(dir) else {
        return found;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if path.is_dir() {
            found.extend(files_holding(&path, bytes));
        } else if std::fs::read(&path).is_ok_and(|held| held == bytes) {
            found.push(path);
        }
    }
    found
}

/// A current settings file at `<config home>/cortexkit/broca.jsonc` reaches broca through the
/// daemon's view and is left byte for byte as it was. A stale file in broca's former folder is
/// left byte for byte as it was too, never rewritten and never saved into broca's data folder.
/// The send is the proof the settings came from the service file: it turns session encryption
/// off, and with the defaults (encrypted storage, and no vault in this rig) broca would refuse
/// the send for want of the storage key.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_current_settings_file_reaches_broca_through_the_gate() {
    let mut current = super::stored_log::plain_storage();
    current["max_same_account_wait"] = serde_json::json!(30);
    let current = serde_json::to_vec_pretty(&current).unwrap();
    let former = serde_json::to_vec_pretty(&serde_json::json!({
        "max_same_account_wait": {"kind": "minutes", "minutes": 5}
    }))
    .unwrap();
    let Some(rig) = Rig::start("current-file", Some(&current), Some(&former)).await else {
        return;
    };
    assert!(
        rig.ready().await,
        "broca never became ready under the gate\n{}",
        rig.logs()
    );
    assert_eq!(
        std::fs::read(rig.config_home.join("cortexkit/broca.jsonc")).unwrap(),
        current,
        "the service settings file is unchanged"
    );
    assert_eq!(
        std::fs::read(rig.config_home.join("cortexkit/broca/broca.jsonc")).unwrap(),
        former,
        "the former folder's file is left as it was"
    );
    assert!(
        files_holding(&rig.data_home, &former).is_empty(),
        "broca saved no copy of a settings file"
    );
    let (ok, detail) = rig.send_succeeds().await;
    assert!(ok, "the send was refused: {detail}\n{}", rig.logs());
}

/// A settings file left only at `~/.config/cortexkit/broca/broca.jsonc` is not copied and not
/// read. broca starts from the service's defaults, so session encryption stays on and a send
/// without a vault is refused — it would succeed if the former file's settings reached broca.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_file_only_in_the_former_folder_is_neither_copied_nor_read() {
    let former = serde_json::to_vec_pretty(&super::stored_log::plain_storage()).unwrap();
    let Some(rig) = Rig::start("former-only", None, Some(&former)).await else {
        return;
    };
    assert!(
        rig.ready().await,
        "broca should become ready on the service's default settings\n{}",
        rig.logs()
    );
    let (ok, detail) = rig.send_succeeds().await;
    assert!(
        !ok,
        "settings from the former folder must not turn session encryption off, yet the send \
         succeeded: {detail}\n{}",
        rig.logs()
    );
    assert_eq!(
        std::fs::read(rig.config_home.join("cortexkit/broca/broca.jsonc")).unwrap(),
        former,
        "the former folder's file is unchanged"
    );
    assert_ne!(
        std::fs::read(rig.config_home.join("cortexkit/broca.jsonc"))
            .ok()
            .as_ref(),
        Some(&former),
        "the former file was not copied to the service settings path"
    );
    assert!(files_holding(&rig.data_home, &former).is_empty());
}

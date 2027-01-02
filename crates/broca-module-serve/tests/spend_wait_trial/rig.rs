use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use broca_protocol::{session::UNSCOPED_SESSION_ROOT, BindIdentity};
use broca_subc::{RouteOpenRetry, SubcConnection};
use broca_test_support::{wait_until, RigChild, EVENT_HANG_GUARD};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use subc_client_rs::{ConsumerOptions, SubcConsumer};
use subc_os::{Process, Signal};

use super::key_trial::{KeyTrial, ROUTING};
use super::model::Model;
use super::peers::{catalog, Peers, ToolGate, TOOL_MODULE};
use super::programs::Programs;

pub(super) const TRACKER: &str = "astrocyte";
pub(super) const RUNNER: &str = "broca";
pub(super) const APPROVALS: &str = "cingulate";
pub(super) const LIMIT: u64 = 100_000_000_000;
const CARD_LIMIT: u64 = 10_000_000;
const APPROVALS_CAPABILITY: &str = "card-requester-astrocyte/v1";
const CALL: Duration = Duration::from_secs(5);
const CUT: &str = "withdrawal-cut";
const ARM_CUT: &str = "arm-withdrawal-cut";

#[derive(Debug, Deserialize)]
struct ChildStamp {
    module_id: String,
    pid: u32,
    start_time: Option<u64>,
}

#[derive(Deserialize)]
struct Roster {
    children: Vec<ChildStamp>,
}

impl ChildStamp {
    fn process(&self, parent: u32) -> Option<Process> {
        let process = Process::open(self.pid).ok().flatten()?;
        (subc_os::parent_pid(self.pid) == Some(parent)
            && process.observe()?.start_time == self.start_time?)
            .then_some(process)
    }
}

struct Daemon {
    child: RigChild,
    stamp: ChildStamp,
    roster: PathBuf,
}

impl Daemon {
    fn roster(&self) -> Result<Roster, String> {
        let bytes = fs::read(&self.roster).map_err(|e| e.to_string())?;
        serde_json::from_slice(&bytes).map_err(|e| e.to_string())
    }
}

impl Drop for Daemon {
    fn drop(&mut self) {
        if let Some(process) = self.stamp.process(std::process::id()) {
            let children = self
                .roster()
                .ok()
                .into_iter()
                .flat_map(|roster| roster.children)
                .filter(|child| {
                    matches!(
                        child.module_id.as_str(),
                        RUNNER | TRACKER | APPROVALS | ROUTING
                    )
                })
                .filter_map(|child| {
                    child
                        .process(self.stamp.pid)
                        .map(|process| (child, process))
                })
                .collect::<Vec<_>>();
            let _ = process.signal(Signal::Terminate);
            // Let the daemon stop its own modules. If it does not, signal only the live
            // children whose parent and start time we captured before initiating shutdown.
            let until = std::time::Instant::now() + Duration::from_secs(10);
            while matches!(self.child.try_wait(), Ok(None)) && std::time::Instant::now() < until {
                std::thread::park_timeout(Duration::from_millis(20));
            }
            for (recorded, process) in children {
                if process.observe().map(|value| value.start_time) == recorded.start_time {
                    let _ = process.signal(Signal::Kill);
                }
            }
        }
    }
}

pub(super) struct Rig {
    daemon: Daemon,
    pub root: PathBuf,
    pub state: PathBuf,
    pub ledger: PathBuf,
    pub model: Model,
    pub tool: Arc<ToolGate>,
    pub identity: BindIdentity,
    pub probe_request: Option<String>,
    pub wire_start: usize,
    connection: SubcConnection,
    connection_file: PathBuf,
    _peers: Peers,
}

impl Rig {
    pub(super) async fn start(root: PathBuf, programs: &Programs, limited: bool) -> Self {
        Self::start_with(root, programs, limited.then_some(LIMIT), false, None).await
    }

    pub(super) async fn start_cards(root: PathBuf, programs: &Programs, cut: bool) -> Self {
        let mut rig = Self::start_with(root, programs, Some(CARD_LIMIT), cut, None).await;
        wait_until("Approvals is ready with its Tracker capability", || async {
            let (entries, _, _) = rig
                .connection
                .catalog_installation(APPROVALS_CAPABILITY)
                .await
                .map_err(|error| error.to_string())?;
            if entries.iter().any(|entry| {
                entry.module_id == APPROVALS
                    && entry.is_running()
                    && broca_subc::catalog_entry_provides(entry, APPROVALS_CAPABILITY)
            }) {
                // A catalog entry can appear before the handler accepts requests.
                match rig
                    .request(APPROVALS, "consent.get", json!({"elicitation_id":"el_0"}))
                    .await
                {
                    Err(error) if error.contains(r#""code":"elicitation_not_owner""#) => Ok(()),
                    other => Err(format!("Approvals probe: {other:?}")),
                }
            } else {
                Err(format!("{entries:?}"))
            }
        })
        .await;
        rig.card_tracker_ready().await;
        wait_until("enabled Tracker advertises the budget contract", || async {
            let (entries, installed, _) = rig
                .connection
                .catalog_installation("budget-limits-known/v1")
                .await
                .map_err(|error| error.to_string())?;
            if installed
                && entries
                    .iter()
                    .any(|entry| entry.module_id == TRACKER && entry.is_running())
            {
                Ok(())
            } else {
                Err(format!("installed={installed}; {entries:?}"))
            }
        })
        .await;
        rig.runner_ready().await;
        rig.probe_request = Some(super::cards::probe_card_flow(&rig).await);
        rig.wire_start = fs::read_to_string(rig.root.join("tracker-wire"))
            .unwrap()
            .len();
        if cut {
            // The readiness Stop must run normally. Arm the crash cut for the next process.
            rig.arm_withdrawal_cut();
            rig.crash_runner().await;
        }
        rig
    }

    pub(super) async fn start_key_trial(
        root: PathBuf,
        programs: &Programs,
        trial: &KeyTrial,
    ) -> Self {
        Self::start_with(root, programs, None, false, Some(trial)).await
    }

    async fn start_with(
        root: PathBuf,
        programs: &Programs,
        day_limit: Option<u64>,
        cut: bool,
        key_trial: Option<&KeyTrial>,
    ) -> Self {
        let cards = programs.approvals.is_some();
        let home = root.join("home");
        let data = root.join("data");
        let config = root.join("config");
        let runtime = root.join("run");
        let state = data.join("cortexkit/broca");
        let ledger = data.join("cortexkit/astrocyte/store.db");
        let file = runtime.join("subc-connection.json");
        for dir in [
            &home,
            &runtime,
            &config.join("cortexkit"),
            &state.join("catalog"),
        ] {
            fs::create_dir_all(dir).unwrap();
        }
        let model = Model::start().await;
        write_json(
            &state.join("catalog/fusiform-lkg.json"),
            &catalog(&model.url, cards),
        );
        broca_test_support::save_verified_model_list(&data, &state);
        let mut settings = json!({"harness_ingest":{"enabled":false},
            "spend_limits":{"at_limit":"refuse","time_zone":"UTC"}});
        if cards {
            settings["spend_limits"]["overall"] = json!({"day_usd":0.01});
            settings["spend_limits"]["at_limit"] = json!("card");
        } else if day_limit.is_some() {
            settings["spend_limits"]["overall"] = json!({"day_usd":100});
        }
        if let Some(trial) = key_trial {
            settings["spend_limits"] = trial.limits();
            write_json(
                &config.join("cortexkit/striatum.jsonc"),
                &trial.routing_settings(),
            );
        }
        write_json(&config.join("cortexkit/astrocyte.jsonc"), &settings);
        let mut runner_settings = json!({
            "providers":{"openai":{"base_url":model.url}},
            "session_storage":{"encryption":"off"},
        });
        if key_trial.is_some() {
            // Name the installed owner explicitly: the request should go to this Routing
            // module even if Broca's discovery snapshot predates its registration.
            runner_settings["account_selection"] = json!({"routing_module":ROUTING});
        }
        write_json(&config.join("cortexkit/broca.jsonc"), &runner_settings);
        // Keep the Tracker installed and enabled while its process is away. An operator disable
        // would test deliberate removal, which is not an outage.
        let launch_tracker = root.join("launch-tracker");
        write_launcher(
            &launch_tracker,
            concat!(
                "#!/bin/sh\n[ -e \"$TRIAL_TRACKER_OFF\" ] && exit 75\n",
                "if [ -n \"$TRIAL_TRACKER_WIRE\" ]; then\n",
                "  exec strace -D -f -qq -A -s 65536 -y -e trace=read,readv,recvfrom,recvmsg,write,writev,sendto,sendmsg -o \"$TRIAL_TRACKER_WIRE\" \"$TRIAL_TRACKER\" \"$@\"\n",
                "fi\nexec \"$TRIAL_TRACKER\" \"$@\"\n",
            ),
        );
        let mut service = json!({
            "version":1,"privileged_operator_prompt":"log",
            "modules":{
                TRACKER:{"program":launch_tracker,"args":[],"enabled":true,
                         "reserved":true,"registration_channel":true,"env":{
                             "TRIAL_TRACKER":programs.tracker,"TRIAL_TRACKER_OFF":root.join("tracker-off")}},
                RUNNER:{"program":env!("CARGO_BIN_EXE_ck-broca"),"args":[],"enabled":true,
                        "reserved":true,"registration_channel":true,"env":{
                            "BROCA_STATE_ROOT":state,"BROCA_TOOL_MODULE":TOOL_MODULE,
                            "BROCA_TEST_HOOKS_SPEND_WAIT_V1":"1"}},
            },
        });
        if let Some(approvals) = &programs.approvals {
            service["modules"][APPROVALS] = json!({"program":approvals,"args":[],
                "enabled":true,"reserved":true,"registration_channel":true});
            // strace -D leaves the Tracker as the daemon's direct child, so the roster still
            // identifies it for shutdown and restart.
            service["modules"][TRACKER]["env"]["TRIAL_TRACKER_WIRE"] =
                json!(root.join("tracker-wire"));
        }
        if let Some(routing) = &programs.routing {
            // Routing opens only the database named by the daemon's registration reply.
            service["storage"] = json!({"backend":"sqlite"});
            service["modules"][ROUTING] = json!({"program":routing,"args":[],
                "enabled":true,"reserved":true,"registration_channel":true});
            service["modules"][RUNNER]["env"]["BROCA_TEST_HOOKS_KEY_SEARCH_V1"] = json!("1");
        }
        if let Some(cut_env) = key_trial.and_then(KeyTrial::cut_env) {
            let launch_runner = root.join("launch-key-trial-runner");
            write_launcher(&launch_runner, &format!(
                "#!/bin/sh\nif [ ! -e \"$TRIAL_CUT_FILE\" ]; then\n  export {cut_env}=\"$TRIAL_CUT_FILE\"\nfi\nexec \"$TRIAL_RUNNER\" \"$@\"\n"
            ));
            let runner = &mut service["modules"][RUNNER];
            runner["program"] = json!(launch_runner);
            runner["env"]["TRIAL_RUNNER"] = json!(env!("CARGO_BIN_EXE_ck-broca"));
            runner["env"]["TRIAL_CUT_FILE"] = json!(root.join("key-trial-cut"));
        }
        if key_trial.is_some() {
            let launch_routing = root.join("launch-routing");
            write_launcher(
                &launch_routing,
                concat!(
                    "#!/bin/sh\nexec strace -D -f -qq -A -s 65536 -y ",
                    "-e trace=read,readv,recvfrom,recvmsg,write,writev,sendto,sendmsg ",
                    "-o \"$TRIAL_ROUTING_WIRE\" \"$TRIAL_ROUTING\" \"$@\"\n",
                ),
            );
            service["modules"][ROUTING]["program"] = json!(launch_routing);
            service["modules"][ROUTING]["env"] = json!({
                "TRIAL_ROUTING":programs.routing,"TRIAL_ROUTING_WIRE":root.join("key-trial-routing-wire"),
            });
        }
        if cut {
            let launch_runner = root.join("launch-runner");
            write_launcher(
                &launch_runner,
                concat!(
                    "#!/bin/sh\nif [ -e \"$TRIAL_ARM_CUT\" ] && [ ! -e \"$TRIAL_CUT_FILE\" ]; then\n",
                    "  export BROCA_TEST_WITHDRAWAL_CUT=\"$TRIAL_CUT_FILE\"\n",
                    "  export BROCA_TEST_WITHDRAWAL_CUT_AT=transport\n",
                    "fi\nexec \"$TRIAL_RUNNER\" \"$@\"\n",
                ),
            );
            let runner = &mut service["modules"][RUNNER];
            runner["program"] = json!(launch_runner);
            runner["env"]["TRIAL_RUNNER"] = json!(env!("CARGO_BIN_EXE_ck-broca"));
            runner["env"]["TRIAL_CUT_FILE"] = json!(root.join(CUT));
            runner["env"]["TRIAL_ARM_CUT"] = json!(root.join(ARM_CUT));
        }
        write_json(&config.join("cortexkit/subc.jsonc"), &service);
        let child = broca_test_support::tokio_rig_command(&programs.daemon, &root, "daemon")
            .unwrap()
            .env_clear()
            .env("PATH", "/usr/bin:/bin")
            .env("HOME", home)
            .env("XDG_DATA_HOME", &data)
            .env("XDG_CONFIG_HOME", config)
            .env("XDG_RUNTIME_DIR", runtime)
            .env("SUBC_PORT", "0")
            .env("SUBC_CONNECTION_FILE", &file)
            .env("SUBC_CGROUP_PLACEMENT", "disabled")
            .arg("--config-store-root")
            .arg(data.join("cortexkit/config-store"))
            .kill_on_drop(true)
            .spawn()
            .expect("start the packaged Linux daemon");
        let child = RigChild::new(child, &root, "daemon");
        let pid = child.id().unwrap();
        let process = Process::open(pid).unwrap().unwrap();
        let start_time = process.observe().expect("daemon process start").start_time;
        let mut daemon = Daemon {
            child,
            stamp: ChildStamp {
                module_id: "daemon".into(),
                pid,
                start_time: Some(start_time),
            },
            roster: data.join("cortexkit/run/live-children.json"),
        };
        let connection = broca_test_support::wait_for_daemon_ready(
            &mut daemon.child,
            &file,
            &root,
            &data,
            SubcConnection::connect,
        )
        .await;
        let tool = Arc::new(ToolGate::default());
        let peers = Peers::register(
            &file,
            &model.url,
            tool.clone(),
            cards,
            key_trial.map(|trial| trial.vault.clone()),
        )
        .await;
        let identity = BindIdentity::new(UNSCOPED_SESSION_ROOT, "spend-wait-trial", "chat");
        let rig = Self {
            daemon,
            root,
            state,
            ledger,
            model,
            tool,
            identity,
            probe_request: None,
            wire_start: 0,
            connection,
            connection_file: file,
            _peers: peers,
        };
        if let Some(trial) = key_trial {
            rig.runner_ready().await;
            trial.ready(&rig).await;
        } else if !cards {
            rig.runner_ready().await;
            rig.wait_tracker_limit(day_limit).await;
        }
        rig
    }

    pub(super) async fn request(
        &self,
        module: &str,
        method: &str,
        params: Value,
    ) -> Result<Value, String> {
        self.request_bound(&self.identity, module, method, params)
            .await
    }

    pub(super) async fn request_bound(
        &self,
        identity: &BindIdentity,
        module: &str,
        method: &str,
        params: Value,
    ) -> Result<Value, String> {
        let route = self
            .connection
            .route_open_management_within(
                module,
                identity,
                RouteOpenRetry::within(CALL, Duration::from_millis(100)),
            )
            .await
            .map_err(|e| e.to_string())?;
        let result = self
            .connection
            .route_request_terminal_with_deadline(
                &route,
                serde_json::to_vec(&json!({"method":method,"params":params})).unwrap(),
                CALL,
            )
            .await;
        let _ = self.connection.route_close(&route).await;
        let bytes = result.map_err(|e| e.to_string())?;
        match bytes {
            Ok(bytes) => {
                let mut value: Value = serde_json::from_slice(&bytes).map_err(|e| e.to_string())?;
                value
                    .as_object_mut()
                    .and_then(|object| object.remove("result"))
                    .ok_or_else(|| format!("{method}: no result in {value}"))
            }
            Err(error) => Err(format!("{method}: {}", String::from_utf8_lossy(&error))),
        }
    }

    pub(super) async fn runner_ready(&self) {
        wait_until("runner management route", || {
            self.request(RUNNER, "role.describe", json!({}))
        })
        .await;
    }

    pub(super) async fn health(&self, module: &str) -> Result<Value, String> {
        let health = self
            .operator()
            .await
            .supervisor_health_probe(module)
            .await
            .map_err(|e| e.to_string())?;
        Ok(json!({"status":health.status,"detail":health.detail,"metrics":health.metrics}))
    }

    pub(super) async fn has_running_capability(
        &self,
        module: &str,
        capability: &str,
    ) -> Result<bool, String> {
        let (entries, _, _) = self
            .connection
            .catalog_installation(capability)
            .await
            .map_err(|e| e.to_string())?;
        Ok(entries.iter().any(|entry| {
            entry.module_id == module
                && entry.is_running()
                && broca_subc::catalog_entry_provides(entry, capability)
        }))
    }

    pub(super) async fn tracker_ready(&self, limited: bool) {
        self.wait_tracker_limit(limited.then_some(LIMIT)).await;
    }

    pub(super) async fn card_tracker_ready(&self) {
        self.wait_tracker_limit(Some(CARD_LIMIT)).await;
    }

    async fn wait_tracker_limit(&self, limit: Option<u64>) {
        wait_until("Tracker settings and current period", || async {
            let status = self
                .request(TRACKER, "spend.limits.status", json!({}))
                .await?;
            let day = &status["overall"]["day"];
            if day["limit_nanos"].as_u64() == limit
                && day["priced_nanos"].is_u64()
                && status["time_zone"] == "UTC"
            {
                Ok(())
            } else {
                Err(status.to_string())
            }
        })
        .await;
    }

    pub(super) fn withdrawal_cut_reached(&self) -> bool {
        self.root.join(CUT).is_file()
    }

    #[cfg(feature = "test-clock")]
    fn arm_withdrawal_cut(&self) {
        fs::write(self.root.join(ARM_CUT), b"").unwrap();
    }

    #[cfg(not(feature = "test-clock"))]
    fn arm_withdrawal_cut(&self) {
        panic!("enable test-clock for the withdrawal cut");
    }

    async fn record_child(&self, module: &str) -> ChildStamp {
        wait_until(module, || async {
            self.daemon
                .roster()?
                .children
                .into_iter()
                .find(|entry| {
                    entry.module_id == module && entry.process(self.daemon.stamp.pid).is_some()
                })
                .ok_or_else(|| format!("no live {module} child"))
        })
        .await
    }

    async fn operator(&self) -> SubcConsumer {
        SubcConsumer::connect_local(
            &self.connection_file,
            ConsumerOptions {
                call_timeout: EVENT_HANG_GUARD,
                ..Default::default()
            },
        )
        .await
        .expect("connect to the isolated daemon's operator control")
    }

    pub(super) async fn set_enabled(&self, module: &str, enabled: bool) {
        let child = if enabled {
            None
        } else {
            Some(self.record_child(module).await)
        };
        let ack = self
            .operator()
            .await
            .supervisor_set_enabled(module, enabled)
            .await
            .unwrap();
        assert!(ack.applied && ack.module_id == module, "{ack:?}");
        if let Some(child) = child {
            wait_until("stopped module has exited", || async {
                if child.process(self.daemon.stamp.pid).is_none() {
                    Ok(())
                } else {
                    Err(format!("child still live: {child:?}"))
                }
            })
            .await;
        }
    }

    pub(super) async fn stop_tracker(&self) {
        let child = self.record_child(TRACKER).await;
        fs::write(
            self.root.join("tracker-off"),
            b"no restart during this outage\n",
        )
        .unwrap();
        let process = child
            .process(self.daemon.stamp.pid)
            .expect("owned Tracker child");
        assert!(process.signal(Signal::Terminate).unwrap(), "{child:?}");
        wait_until("enabled but absent Tracker", || async {
            let (entries, installed, complete) = self
                .connection
                .catalog_installation("budget-limits-known/v1")
                .await
                .map_err(|e| e.to_string())?;
            if child.process(self.daemon.stamp.pid).is_none()
                && installed
                && !entries.iter().any(|entry| {
                    entry.module_id == TRACKER && broca_subc::catalog_entry_is_present(entry)
                })
            {
                Ok(())
            } else {
                Err(format!(
                    "installed={installed}; complete={complete:?}; entries={entries:?}"
                ))
            }
        })
        .await;
    }

    pub(super) async fn start_tracker(&self) {
        // Restart the still-enabled module explicitly: the gate can exhaust the supervisor's
        // automatic crash restarts while the Tracker is kept away.
        fs::remove_file(self.root.join("tracker-off")).unwrap();
        let ack = self
            .operator()
            .await
            .supervisor_restart(TRACKER, Some(0))
            .await
            .unwrap();
        assert!(ack.applied && ack.module_id == TRACKER, "{ack:?}");
    }

    pub(super) async fn crash_runner(&self) {
        assert_eq!(self.daemon.child.id(), Some(self.daemon.stamp.pid));
        let before = self.record_child(RUNNER).await;
        let process = before
            .process(self.daemon.stamp.pid)
            .expect("owned runner child");
        assert!(process.signal(Signal::Kill).unwrap(), "{before:?}");
        wait_until("supervisor starts a different runner", || async {
            self.daemon
                .roster()?
                .children
                .into_iter()
                .find(|child| {
                    child.module_id == RUNNER
                        && (child.pid, child.start_time) != (before.pid, before.start_time)
                        && child.process(self.daemon.stamp.pid).is_some()
                })
                .ok_or_else(|| format!("no replacement for {before:?}"))
        })
        .await;
        self.runner_ready().await;
    }
}

fn write_json(path: &Path, value: &impl Serialize) {
    fs::write(path, serde_json::to_vec_pretty(value).unwrap()).unwrap();
}

fn write_launcher(path: &Path, script: &str) {
    fs::write(path, script).unwrap();
    fs::set_permissions(path, fs::Permissions::from_mode(0o700)).unwrap();
}

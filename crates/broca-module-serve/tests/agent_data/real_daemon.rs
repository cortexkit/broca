//! Two real supervised broca processes, each with a daemon-attested stand-in for the mover and one
//! for the session door. The daemons, broca and the wire between them are real. The door isn't: it
//! is [`session_door::Door`], which answers as Engram's recorded samples do, with each computer's
//! own streams and with cuts that go through a folder in place of the hub. Whether the real Engram
//! goes together with broca is only shown where both are installed.
use super::*;
use broca_subc::{RouteHandle, RouteOpenRetry, SubcConnection};
use broca_test_support::{event_timeout, wait_until, EVENT_HANG_GUARD};
use std::{
    fmt::Write as _,
    path::Path,
    time::{Duration, Instant},
};
use subc_control::ConsumerIdentity;
use subc_protocol::manifest::{InternalTransport, ModuleManifest, ProviderRole};

#[path = "real_daemon/session_door.rs"]
mod session_door;
use session_door::Door;

/// The module that owns the chats of [`parts`], and so may read them and release their parts.
const OWNER: &str = "prefrontal-core";

/// Serves a [`Door`] to the modules that the daemon says are calling.
struct DoorProvider {
    folder: PathBuf,
    door: Mutex<Door>,
    /// The module at the other end of each route.
    callers: Mutex<BTreeMap<(u16, u32), String>>,
}
fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}
fn unhex(bytes: &str) -> Vec<u8> {
    (0..bytes.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&bytes[i..i + 2], 16).unwrap())
        .collect()
}
#[async_trait]
impl subc_client_rs::ModuleHandler for DoorProvider {
    async fn on_bind(
        &self,
        bind: &subc_client_rs::RouteBindRequest,
    ) -> subc_client_rs::BindDecision {
        let Some(subc_protocol::Principal::Reserved { module_id }) = &bind.principal else {
            panic!("the daemon names the calling module: {:?}", bind.principal);
        };
        if module_id == "broca" {
            let observed = self.folder.join("broca-principal-observed");
            std::fs::write(observed, b"reserved:broca").unwrap();
        }
        let route = (bind.handle.channel, bind.handle.epoch);
        let mut callers = self.callers.lock().unwrap();
        callers.insert(route, module_id.clone());
        subc_client_rs::BindDecision::accept()
    }
    async fn handle(
        &self,
        context: subc_client_rs::RequestCtx,
        bytes: Vec<u8>,
    ) -> subc_client_rs::HandlerOutcome {
        use subc_client_rs::HandlerOutcome;
        let request: Value = serde_json::from_slice(&bytes).unwrap();
        let (method, params) = (request["method"].as_str().unwrap(), &request["params"]);
        let route = context.route_handle();
        let route = (route.channel, route.epoch);
        let caller = self.callers.lock().unwrap()[&route].clone();
        assert!(
            caller != "broca" || params.get("stream").is_none(),
            "the door derives stream from the principal"
        );
        let answer = self.door.lock().unwrap().call(&caller, method, params);
        match answer {
            Ok(mut result) => {
                if params.get("cutId").is_some() && self.folder.join("omit-digest").exists() {
                    result.as_object_mut().unwrap().remove("digest");
                }
                HandlerOutcome::Response(serde_json::to_vec(&json!({"result":result})).unwrap())
            }
            Err(refusal) => {
                let (code, message) = (refusal.code.to_owned(), refusal.message);
                match refusal.detail {
                    None => HandlerOutcome::Error { code, message },
                    Some(detail) => HandlerOutcome::ErrorWithDetail {
                        code,
                        message,
                        detail,
                    },
                }
            }
        }
    }
}

#[test]
#[ignore = "supervised fake door process, launched only by the real-daemon test"]
fn supervised_fake_session_door() {
    let _ = subc_os::launch_nonce();
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let connection = PathBuf::from(std::env::var_os("BROCA_TEST_CONNECTION_FILE").unwrap());
        let folder = PathBuf::from(std::env::var_os("BROCA_TEST_DOOR_FOLDER").unwrap());
        let hub = PathBuf::from(std::env::var_os("BROCA_TEST_DOOR_HUB").unwrap());
        let door = Door::new(std::env::var("BROCA_TEST_DOOR_COMPUTER").unwrap(), hub);
        let manifest = ModuleManifest::builder("engram", "0.0.0")
            .provides(vec![ProviderRole::InternalService {
                service_id: "session-door".into(),
                transport: InternalTransport::Bulk,
                agent_facing: false,
                operations: vec![
                    "session.offsets".into(),
                    "session.admit".into(),
                    "session.digest".into(),
                    "session.read".into(),
                    "session.discard".into(),
                    "cut.seal".into(),
                    "cut.takeover".into(),
                    "cut.accept".into(),
                    "cut.handoff".into(),
                    "cut.release".into(),
                    "cut.read".into(),
                    "stand_in.stream".into(),
                ],
            }])
            .build();
        let provider = DoorProvider {
            folder,
            door: Mutex::new(door),
            callers: Default::default(),
        };
        let (_, serving) = subc_client_rs::serve_with_handle(&connection, manifest, provider)
            .await
            .unwrap();
        serving.await.unwrap();
    });
}

fn live_logs(state_root: &Path) -> String {
    let supervisor = state_root.join("supervisor");
    let data_home = supervisor.join("data/cortexkit");
    let mut logs = broca_test_support::rig_process_logs(&supervisor, "daemon");
    logs.push_str(&broca_test_support::rig_log_diagnostics(
        &data_home, state_root,
    ));
    for module in ["engram", "entorhinal"] {
        broca_test_support::append_file_tail(
            &mut logs,
            &format!("supervised {module} stderr"),
            &data_home.join(format!("run/logs/{module}.stderr.log")),
        );
    }
    logs
}

struct LiveLogGuard {
    roots: Option<[PathBuf; 2]>,
    started: Instant,
    phases: Mutex<Vec<(&'static str, Duration)>>,
}
impl LiveLogGuard {
    fn new() -> Self {
        Self {
            roots: None,
            started: Instant::now(),
            phases: Mutex::default(),
        }
    }
    fn mark(&self, phase: &'static str) {
        self.phases
            .lock()
            .unwrap()
            .push((phase, self.started.elapsed()));
    }
    fn diagnostics(&self) -> String {
        let mut output = String::new();
        let phases = self.phases.lock().unwrap();
        if !phases.is_empty() {
            writeln!(output, "\nAgent-data fixture phases:").unwrap();
            for (phase, elapsed) in phases.iter() {
                writeln!(output, "  +{} ms: {phase}", elapsed.as_millis()).unwrap();
            }
        }
        drop(phases);
        if let Some(roots) = &self.roots {
            for root in roots {
                output.push_str(&live_logs(root));
            }
        }
        output
    }
}
impl Drop for LiveLogGuard {
    fn drop(&mut self) {
        if std::thread::panicking() {
            let diagnostics = self.diagnostics();
            if !diagnostics.is_empty() {
                eprintln!("{diagnostics}");
            }
        }
    }
}

#[test]
fn real_daemon_failure_diagnostics_include_each_module_and_daemon() {
    let mut logs = LiveLogGuard::new();
    logs.mark("program staging");
    logs.mark("source startup and routes");
    let roots = [root("source-logs"), root("receiver-logs")];
    for (index, state_root) in roots.iter().enumerate() {
        let directory = state_root.join("supervisor/data/cortexkit/run/logs");
        std::fs::create_dir_all(&directory).unwrap();
        for module in ["broca", "engram", "entorhinal"] {
            std::fs::write(
                directory.join(format!("{module}.stderr.log")),
                format!("{module} startup failure {index}"),
            )
            .unwrap();
        }
        std::fs::write(
            directory.join("subc.2026-10-16.log"),
            format!("daemon spawn failure {index}"),
        )
        .unwrap();
    }
    logs.roots = Some(roots);
    let diagnostics = logs.diagnostics();
    assert!(
        diagnostics.contains(" ms: program staging\n"),
        "{diagnostics}"
    );
    assert!(
        diagnostics.contains(" ms: source startup and routes\n"),
        "{diagnostics}"
    );
    for index in 0..2 {
        for module in ["broca", "engram", "entorhinal"] {
            assert!(
                diagnostics.contains(&format!("{module} startup failure {index}")),
                "{diagnostics}"
            );
        }
        assert!(
            diagnostics.contains(&format!("daemon spawn failure {index}")),
            "{diagnostics}"
        );
    }
}

struct DaemonPrograms {
    daemon: PathBuf,
    fake_aft: PathBuf,
    broca: PathBuf,
    door: PathBuf,
}

/// One computer: a daemon with broca, a session door, and the two modules that ask for things here,
/// the mover and the chats' owner.
struct Live {
    daemon: broca_test_support::RigChild,
    conn: Arc<SubcConnection>,
    route: RouteHandle,
    /// The mover's route to the session door.
    door: RouteHandle,
    owner: Arc<SubcConnection>,
    /// The computer's id on the hub.
    computer: String,
    /// The computer's state root.
    logs: PathBuf,
}

/// A connection that the daemon attests as the supervised module `id`, by the nonce it gave it.
async fn connect_as(connection: &Path, id: &str, nonce: &Path) -> Arc<SubcConnection> {
    let identity = ConsumerIdentity {
        module_id: id.into(),
        launch_nonce: std::fs::read_to_string(nonce).unwrap().trim().into(),
    };
    let connected = SubcConnection::connect_with_consumer_identity(connection, Some(identity));
    Arc::new(connected.await.unwrap())
}

fn patience() -> RouteOpenRetry {
    RouteOpenRetry {
        budget: EVENT_HANG_GUARD,
        max_interval: Duration::from_millis(200),
    }
}

impl Live {
    /// Starts the computer `name`, one hexadecimal digit. `shared` is the folder of the test, with
    /// the hub that its computers reach.
    async fn start(rig: &Rig, shared: &Path, name: &str, programs: &DaemonPrograms) -> Self {
        let (door, hub) = (shared.join(name), shared.join("hub"));
        std::fs::create_dir_all(&door).unwrap();
        let computer = name.repeat(32);
        let root = rig.root.join("supervisor");
        let config = root.join("config");
        let runtime = root.join("runtime");
        let data = root.join("data");
        let home = root.join("home");
        for path in [&config.join("cortexkit"), &runtime, &data, &home] {
            std::fs::create_dir_all(path).unwrap();
        }
        broca_test_support::save_verified_model_list(&data, &rig.root);
        let connection = runtime.join("subc-connection.json");
        let nonce = root.join("entorhinal.nonce");
        let owner_nonce = root.join("owner.nonce");
        #[cfg(unix)]
        let (door_program, door_args) = {
            use std::os::unix::fs::PermissionsExt;
            let script = root.join("fake-engram.sh");
            let quoted = programs.door.to_string_lossy().replace('\'', "'\\''");
            std::fs::write(&script,format!("#!/bin/sh\nexec '{quoted}' --exact real_daemon::supervised_fake_session_door --ignored --nocapture\n")).unwrap();
            std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o700)).unwrap();
            (script, Vec::<&str>::new())
        };
        #[cfg(windows)]
        let (door_program, door_args) = (
            &programs.door,
            vec![
                "--exact",
                "real_daemon::supervised_fake_session_door",
                "--ignored",
                "--nocapture",
                // The daemon appends `--subc <path>`; the helper gets its path from env.
                "--",
            ],
        );
        std::fs::create_dir_all(config.join("cortexkit")).unwrap();
        std::fs::write(
            config.join("cortexkit/broca.jsonc"),
            "{\n  // no deployment-key vault here: sessions are stored plain\n  \"session_storage\": {\"encryption\": \"off\"},\n}\n",
        )
        .unwrap();
        let config_file = config.join("cortexkit/subc.jsonc");
        std::fs::write(&config_file,serde_json::to_vec_pretty(&json!({"version":1,"modules":{
            "broca":{"program":programs.broca,"args":[],"enabled":true,"reserved":true,"env":{
                "BROCA_STATE_ROOT":rig.root,"BROCA_PROVIDER_BASE_URL":"http://127.0.0.1:9","XDG_DATA_HOME":data}},
            "entorhinal":{"program":programs.fake_aft,"args":[],"enabled":true,"reserved":true,"env":{
                "FAKE_AFT_MODULE_ID":"entorhinal","FAKE_AFT_LAUNCH_NONCE_PATH":nonce}},
            OWNER:{"program":programs.fake_aft,"args":[],"enabled":true,"reserved":true,"env":{
                "FAKE_AFT_MODULE_ID":OWNER,"FAKE_AFT_LAUNCH_NONCE_PATH":owner_nonce}},
            "engram":{"program":door_program,"args":door_args,"enabled":true,"reserved":true,"env":{
                "BROCA_TEST_CONNECTION_FILE":connection,"BROCA_TEST_DOOR_FOLDER":door,
                "BROCA_TEST_DOOR_HUB":hub,"BROCA_TEST_DOOR_COMPUTER":computer}}
        }})).unwrap()).unwrap();
        let child = broca_test_support::tokio_rig_command(&programs.daemon, &root, "daemon")
            .unwrap()
            .env("XDG_CONFIG_HOME", &config)
            .env("XDG_RUNTIME_DIR", &runtime)
            .env("XDG_DATA_HOME", &data)
            .env("HOME", &home)
            .env("SUBC_PORT", "0")
            .env_remove("BROCA_STATE_ROOT")
            .env_remove("SUBC_MODULE_ID")
            .env_remove("SUBC_LAUNCH_NONCE")
            .env_remove("SUBC_LAUNCH_NONCE_FD")
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let mut daemon = broca_test_support::RigChild::new(child, &root, "daemon");
        wait_until(
            "agent-data daemon connection and its callers' nonces",
            || {
                assert!(
                    daemon.try_wait().unwrap().is_none(),
                    "daemon exited during boot: {}",
                    live_logs(&rig.root)
                );
                let there = [&connection, &nonce, &owner_nonce].map(|path| path.exists());
                std::future::ready(if there == [true; 3] {
                    Ok(())
                } else {
                    Err(format!(
                        "connection and nonces: {there:?}; {}",
                        live_logs(&rig.root)
                    ))
                })
            },
        )
        .await;
        let conn = connect_as(&connection, "entorhinal", &nonce).await;
        let owner = connect_as(&connection, OWNER, &owner_nonce).await;
        let identity = BindIdentity::new("/driver", "fake-entorhinal", "move");
        let open = async |module: &str, service: &str| {
            conn.route_open_internal_service_within(module, service, &identity, patience())
                .await
                .unwrap_or_else(|error| panic!("{error}: {}", live_logs(&rig.root)))
        };
        let route = open("broca", "agent-data").await;
        let door = open("engram", "session-door").await;
        Self {
            daemon,
            conn,
            route,
            door,
            owner,
            computer,
            logs: rig.root.clone(),
        }
    }
    /// What the module at the other end of `route` answers.
    async fn ask(
        &self,
        conn: &SubcConnection,
        route: &RouteHandle,
        method: &str,
        params: Value,
    ) -> Result<Value, Value> {
        let request = serde_json::to_vec(&json!({"method":method,"params":params})).unwrap();
        let answer = conn
            .route_unary_reply(route, request, EVENT_HANG_GUARD)
            .await
            .unwrap_or_else(|e| panic!("{method}: {e}: {}", live_logs(&self.logs)));
        match answer {
            Ok(bytes) => Ok(serde_json::from_slice::<Value>(&bytes).unwrap()["result"].clone()),
            Err(error) => Err(serde_json::to_value(error).unwrap()),
        }
    }
    /// What broca answers the mover.
    async fn call(&self, method: &str, params: Value) -> Result<Value, Value> {
        let method = format!("agent_data.{method}");
        self.ask(&self.conn, &self.route, &method, params).await
    }
    /// What the session door answers the mover, which it never refuses here.
    async fn door(&self, method: &str, params: Value) -> Value {
        let answer = self.ask(&self.conn, &self.door, method, params).await;
        answer.unwrap_or_else(|refusal| panic!("{method}: {refusal}"))
    }
    /// What broca answers the owner of `session` on a route to it.
    async fn owner(
        &self,
        session: &BindIdentity,
        method: &str,
        params: Value,
    ) -> Result<Value, Value> {
        let opened = self
            .owner
            .route_open_management_within("broca", session, patience());
        let route = opened
            .await
            .unwrap_or_else(|error| panic!("{error}: {}", live_logs(&self.logs)));
        let answer = self.ask(&self.owner, &route, method, params).await;
        let _ = self.owner.route_close(&route).await;
        answer
    }
    async fn stop(mut self) {
        let _ = self.conn.route_close(&self.route).await;
        #[cfg(unix)]
        self.daemon.kill().await.unwrap();
        #[cfg(windows)]
        broca_test_support::kill_and_reap_tree(&mut self.daemon);
    }
}
/// Seals what `from`'s broca announced in its answer to `prepare`, and brings the cut to `to`.
async fn send_cut(from: &Live, to: &Live, cut: &str, prepared: &Value) {
    let items = prepared["items"].as_array().unwrap().iter().map(|item| {
        json!({"sessionRef":item["sessionRef"],"stream":item["stream"],
            "endOffset":item["endOffset"],"digest":item["digest"]})
    });
    let items: Vec<_> = items.collect();
    let seal = json!({"cutId":cut,"receiver":to.computer,"items":items});
    from.door("cut.seal", seal).await;
    let takeover = json!({"cutId":cut,"author":from.computer});
    to.door("cut.takeover", takeover).await;
}

/// The mover's last calls to both session doors. Until its own release a door keeps the streams
/// that the cut names, so `to` goes on keeping them unless it `releases`.
async fn end_cut(from: &Live, to: &Live, cut: &str, releases: bool) {
    let params = json!({"cutId":cut});
    to.door("cut.accept", params.clone()).await;
    from.door("cut.handoff", params.clone()).await;
    from.door("cut.release", params.clone()).await;
    if releases {
        to.door("cut.release", params).await;
    }
}

/// Prepare the programs both computers launch, unless the optional daemon fixtures are absent.
fn daemon_rigs(logs: &LiveLogGuard) -> Option<DaemonPrograms> {
    let daemon_bin = broca_test_support::subc_bin("ck-subc", "SUBC_CORE_BIN");
    let fake_bin = broca_test_support::subc_bin("fake-aft-stub", "FAKE_AFT_STUB_BIN");
    if !daemon_bin.exists() || !fake_bin.exists() {
        assert!(
            std::env::var_os("BROCA_REQUIRE_SUBC").is_none(),
            "real agent-data lane requires ck-subc and fake-aft-stub"
        );
        eprintln!("SKIP real agent-data lane: daemon rigs are absent");
        return None;
    }
    // Both computers use the same staged executables. Re-resolving them hashes the builds again.
    logs.mark("program staging");
    let scratch = broca_test_support::scratch_root();
    let programs = DaemonPrograms {
        daemon: daemon_bin,
        fake_aft: fake_bin,
        // Use the dev name so operator tools don't confuse the fixture with the installed module.
        broca: broca_test_support::ckdev_binary(env!("CARGO_BIN_EXE_ck-broca"), &scratch),
        // The build directory may be on removable storage, where macOS can block the door's exec.
        door: broca_test_support::ckdev_binary(std::env::current_exe().unwrap(), &scratch),
    };
    logs.mark("program staging complete");
    Some(programs)
}

/// The two computers' state roots, `tag`-source and `tag`-receiver.
async fn computers(tag: &str) -> [Rig; 2] {
    // The daemons keep their sessions plain: no vault holds a deployment key here.
    let plain = || {
        broca_session_store::keys::DeploymentKey::new(7, &[4; 32])
            .creating(broca_session_store::keys::Cipher::None)
    };
    let open = |name: &str| {
        let folder = root(&format!("{tag}-{name}"));
        rig(folder, Arc::new(FakeDoor::default()), plain())
    };
    [open("source").await, open("receiver").await]
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_real_daemons_move_and_move_back_through_the_attested_door() {
    let mut logs = LiveLogGuard::new();
    let Some(programs) = daemon_rigs(&logs) else {
        return;
    };
    let shared = root("real-door");
    let [source, receiver] = computers("real").await;
    // Keep the log paths outside the timed future: cancelling startup must not
    // discard the only diagnostics for a module that never registered.
    logs.roots = Some([source.root.clone(), receiver.root.clone()]);
    event_timeout(
        "two real agent-data daemons move and move back",
        async {
            logs.mark("source seed");
            let session = source.session("real-move");
            source.seed(&session, true).await;
            let params = source.params(CUT, std::slice::from_ref(&session));
            let reference = params["refs"][0]["ref"].as_str().unwrap();
            let before = source.stored(&session);
            logs.mark("source startup and routes");
            let from = Live::start(&source, &shared, "a", &programs).await;
            logs.mark("receiver startup and routes");
            let to = Live::start(&receiver, &shared, "b", &programs).await;
            logs.mark("outbound move");
            let prepared = from.call("prepare", params.clone()).await.unwrap();
            let exported = from.call("export", params.clone()).await.unwrap();
            assert_eq!(from.call("export", params.clone()).await.unwrap(), exported);
            let own = json!({"sessionRef":reference,"stream":"reserved:broca"});
            let stream = from.door("stand_in.stream", own).await;
            assert_eq!(
                unhex(stream["bytes"].as_str().unwrap()),
                std::fs::read(
                    source
                        .root
                        .join("session-store-moves/streams")
                        .join(broca_core::session_addr(&session))
                )
                .unwrap()
            );
            send_cut(&from, &to, CUT, &prepared).await;
            let omit_digest = shared.join("b/omit-digest");
            std::fs::write(&omit_digest, b"missing required sealed digest").unwrap();
            assert_code(to.call("import", params.clone()).await, "unavailable");
            assert_nothing_staged(&receiver);
            std::fs::remove_file(omit_digest).unwrap();
            to.call("import", params.clone()).await.unwrap();
            to.call("activate", params.clone()).await.unwrap();
            receiver.registry.check_move(&session, true).unwrap();
            let mut release = params.clone();
            release["holder"] = json!("receiver-mac");
            from.call("release", release).await.unwrap();
            assert!(source.registry.check_move(&session, false).is_err());
            assert_ne!(source.stored(&session), before);
            end_cut(&from, &to, CUT, true).await;
            logs.mark("return move");
            receiver.extend(&session).await;
            let back = receiver.params(BACK, std::slice::from_ref(&session));
            let prepared = to.call("prepare", back.clone()).await.unwrap();
            to.call("export", back.clone()).await.unwrap();
            send_cut(&to, &from, BACK, &prepared).await;
            // Another cut of the same copy. The chat has moved past it when it is asked about.
            let fork_cut = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
            send_cut(&to, &from, fork_cut, &prepared).await;
            // The computer the chat left must not hold its return as busy.
            assert_eq!(
                from.call("busy", json!({"refs":back["refs"]}))
                    .await
                    .unwrap(),
                json!({"refs":[{"state":"idle"}]})
            );
            assert_eq!(
                from.call("diverged", back.clone()).await.unwrap(),
                json!({"refs":[{"state":"at_cut"}]})
            );
            from.call("import", back.clone()).await.unwrap();
            from.call("activate", back).await.unwrap();
            end_cut(&to, &from, BACK, true).await;
            assert!(source.registry.check_move(&session, true).is_ok());
            // Work done here after the session came back is ahead of any cut of its old copy.
            source.extend(&session).await;
            let fork = source.params(fork_cut, std::slice::from_ref(&session));
            let fork_files = source.stored(&session);
            assert_eq!(
                from.call("diverged", fork.clone()).await.unwrap(),
                json!({"refs":[{"state":"advanced"}]})
            );
            assert_code(from.call("import", fork).await, "local_advanced");
            assert_eq!(source.stored(&session), fork_files);
            assert_eq!(
                std::fs::read_to_string(shared.join("a/broca-principal-observed")).unwrap(),
                "reserved:broca"
            );
            logs.mark("source stop");
            from.stop().await;
            logs.mark("receiver stop");
            to.stop().await;
        },
        || logs.diagnostics(),
    )
    .await
    .expect("agent-data real-daemon lane exceeded its own deadline");
}

/// What becomes of the first copy of the chat's part at the computer that it was sent to, before
/// that computer sends the part back.
#[derive(Clone, Copy, PartialEq)]
enum FirstCopy {
    /// The door discarded it, because no cut names it any more.
    Discarded,
    /// The first cut still names it, so the door refuses to discard it.
    StillNamed,
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_real_daemons_return_a_chats_part_after_the_door_discarded_the_first_copy() {
    a_chat_goes_there_and_back_with_its_part("discarded", FirstCopy::Discarded).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_real_daemons_return_a_chats_part_behind_a_first_copy_that_the_door_keeps() {
    a_chat_goes_there_and_back_with_its_part("still-named", FirstCopy::StillNamed).await;
}

/// The chat as its owner reads it from the computer `at`, in small pages over all its parts, with
/// the picture in the old part.
async fn opened(at: &Live, chat: &BindIdentity) -> (Vec<Value>, Vec<u8>) {
    use base64::Engine as _;
    let mut messages = Vec::new();
    let mut from = json!(1);
    while !from.is_null() {
        let page = json!({"from_ordinal":from,"limit":2,"include_display_facts":true,
            "include_tools":true});
        let mut page = at.owner(chat, "session.read", page).await.unwrap();
        messages.append(page["messages"].as_array_mut().unwrap());
        from = page["next_from_ordinal"].take();
    }
    let sha256 = broca_records::move_fence::digest(parts::PHOTO);
    let whole = json!({"sha256":sha256,"offset":0,"length":parts::PHOTO.len()});
    let picture = at.owner(chat, "session.media_read", whole).await.unwrap();
    let picture = base64::engine::general_purpose::STANDARD
        .decode(picture["data"].as_str().unwrap())
        .unwrap();
    (messages, picture)
}

/// What each message of [`parts::switched_once`] begins with. The last two are in the session that
/// the chat runs in, the others in its older part.
const SAID: [&str; 9] = [
    "first",
    "Done.",
    "read a",
    "let me look",
    "file contents",
    "It says file contents.",
    "look at this",
    "third",
    "fourth",
];

/// That `messages` are the chat's own and after them those that begin with `later`: each once, in
/// order, and numbered without a gap.
fn assert_whole(messages: &[Value], later: &[&str]) {
    let begins = |message: &Value| {
        let block = &message["message"]["content"][0];
        let text = block["text"].as_str().or(block["output"]["text"].as_str());
        text.unwrap().to_owned()
    };
    let said: Vec<_> = messages.iter().map(begins).collect();
    assert_eq!(said, [&SAID, later].concat());
    let ordinals: Vec<_> = messages.iter().map(|m| m["ordinal"].as_u64()).collect();
    let expected: Vec<_> = (1..=messages.len() as u64).map(Some).collect();
    assert_eq!(ordinals, expected);
}

/// The part's stream in the session door of `at`.
async fn part_stream(at: &Live, part: &contract::refs::Ref) -> Value {
    let stream = contract::stream_ref(&part.ref_kind, &part.r#ref);
    let own = json!({"sessionRef":stream,"stream":"reserved:broca"});
    at.door("stand_in.stream", own).await
}

/// Waits until broca at `at` has no stream of a part left to discard.
async fn discarded(at: &Live, part: &contract::refs::Ref) {
    wait_until("the door to have discarded the part's stream", async || {
        let waiting = broca_records::move_fence::hold::used_part_streams(&at.logs).unwrap();
        if waiting.is_empty() {
            return Ok(());
        }
        let mut stream = part_stream(at, part).await;
        stream["bytes"].take();
        Err(format!("still noted: {waiting:?}; the door: {stream}"))
    })
    .await;
    let stream = part_stream(at, part).await;
    let end = stream["bytes"].as_str().unwrap().len() / 2;
    assert_eq!(stream["floor"], end, "{}", stream["discards"]);
}

/// Moves the chat with its part from one computer to the other as the mover does. The part's item
/// in the cut, as `to`'s door has it.
async fn move_with_part(
    from: &Live,
    to: &Live,
    cut: &str,
    chat: &parts::SwitchedOnce,
    ends_at_receiver: bool,
) -> Value {
    let refs = json!([parts::session_ref(&chat.now), parts::part_ref(&chat.lived)]);
    let params = json!({"cutId":cut,"refs":refs});
    let mut prepare = params.clone();
    prepare["others"] = json!([]);
    let prepared = from.call("prepare", prepare).await.unwrap();
    from.call("export", params.clone()).await.unwrap();
    send_cut(from, to, cut, &prepared).await;
    to.call("import", params.clone()).await.unwrap();
    to.call("activate", params.clone()).await.unwrap();
    let read = to.door("cut.read", json!({"cutId":cut})).await;
    let mut release = params;
    release["holder"] = json!(to.computer);
    from.call("release", release).await.unwrap();
    end_cut(from, to, cut, ends_at_receiver).await;
    let announced = &prepared["items"][1];
    let items = read["items"].as_array().unwrap();
    let of_part = |item: &&Value| item["sessionRef"] == announced["sessionRef"];
    let item = items.iter().find(of_part).unwrap();
    assert_eq!(item["endOffset"], announced["endOffset"]);
    item.clone()
}

/// What the owner is told who releases the chat's part at the computer `at`. Until broca has
/// counted after its start which sessions need which part, it says to try again.
async fn release_part(at: &Live, chat: &parts::SwitchedOnce) -> Result<Value, Value> {
    let part = json!({"store":chat.part.store,"locator":chat.part.part.locator,
        "incarnation":chat.part.part.incarnation});
    let request = json!({"request_key":"release","part":part});
    let method = "sealed_history.release_part";
    wait_until("an answer to the release of the part", async || {
        match at.owner(&chat.now, method, request.clone()).await {
            Err(refusal) if refusal["code"] == "transient" => Err(refusal.to_string()),
            answer => Ok(answer),
        }
    })
    .await
}

/// That nothing `session` held is left in the store of `rig`. What stays is a note that it was
/// deleted, and empty lock files.
fn assert_deleted(rig: &Rig, session: &BindIdentity) {
    let mut left = rig.stored(session);
    left.retain(|path, bytes| {
        let mut folders = path.components();
        !bytes.is_empty() && !folders.any(|folder| folder.as_os_str() == "expired")
    });
    assert!(left.is_empty(), "{:?}", left.keys());
}

/// A chat with one older part goes to another computer, where a message is sent, and comes home.
/// Each computer's session door has the part's stream of its own, so the copy that comes back meets
/// what became of the first copy where it leaves and where it arrives.
async fn a_chat_goes_there_and_back_with_its_part(tag: &str, first_copy: FirstCopy) {
    let mut logs = LiveLogGuard::new();
    let Some(programs) = daemon_rigs(&logs) else {
        return;
    };
    let shared = root(&format!("{tag}-door"));
    let [home, away] = computers(tag).await;
    logs.roots = Some([home.root.clone(), away.root.clone()]);
    logs.mark("source seed");
    let chat = parts::switched_once(&home).await;
    let part = parts::part_ref(&chat.lived);
    logs.mark("source startup and routes");
    let at_home = Live::start(&home, &shared, "a", &programs).await;
    logs.mark("receiver startup and routes");
    let there = Live::start(&away, &shared, "b", &programs).await;
    logs.mark("outbound move");
    let before = opened(&at_home, &chat.now).await;
    assert_whole(&before.0, &[]);
    assert_eq!(before.1, parts::PHOTO);

    let is_over = first_copy == FirstCopy::Discarded;
    let first = move_with_part(&at_home, &there, CUT, &chat, is_over).await;
    assert_eq!(first["floor"], 0);
    let first_end = first["endOffset"].as_u64().unwrap();
    assert_eq!(opened(&there, &chat.now).await, before);
    let released = release_part(&at_home, &chat).await.unwrap();
    assert_eq!(released, json!({"released":true}));
    assert_deleted(&home, &chat.lived);
    discarded(&at_home, &part).await;
    if is_over {
        discarded(&there, &part).await;
    }

    parts::say(&away, &chat.now, &chat.start, "said there", false).await;
    let after = opened(&there, &chat.now).await;
    assert_eq!(after.0[..before.0.len()], before.0);
    assert_whole(&after.0, &["said there"]);

    logs.mark("return move");
    let second = move_with_part(&there, &at_home, BACK, &chat, true).await;
    let stream = part_stream(&there, &part).await;
    let bytes = unhex(stream["bytes"].as_str().unwrap());
    let end = second["endOffset"].as_u64().unwrap();
    assert_eq!(bytes.len() as u64, end);
    // Two whole copies, one behind the other. The cut holds both or only the second.
    for copy in [&bytes[..first_end as usize], &bytes[first_end as usize..]] {
        assert!(copy.starts_with(b"broca-store-export/1\n"));
    }
    let asked = stream["discards"].as_array().unwrap();
    if is_over {
        assert_eq!(second["floor"], first_end);
        assert!(asked.iter().any(|asked| asked["answer"] == first_end));
    } else {
        assert_eq!(second["floor"], 0);
        assert!(!asked.is_empty());
        let refused = |asked: &Value| asked["answer"] == "trim_cut_reserved";
        assert!(asked.iter().all(refused), "{asked:?}");
        there.door("cut.release", json!({"cutId":CUT})).await;
    }
    assert_eq!(opened(&at_home, &chat.now).await, after);
    let needed = release_part(&at_home, &chat).await.unwrap_err();
    assert_eq!(needed["code"], "sealed_part_in_use", "{needed}");
    let released = release_part(&there, &chat).await.unwrap();
    assert_eq!(released, json!({"released":true}));
    assert_deleted(&away, &chat.lived);
    // Nothing of the part stays behind in either door.
    for computer in [&at_home, &there] {
        discarded(computer, &part).await;
    }
    logs.mark("source stop");
    at_home.stop().await;
    logs.mark("receiver stop");
    there.stop().await;
}

#[tokio::test]
async fn required_daemon_lane_refuses_to_skip_missing_binaries() {
    let missing = root("required-missing-rigs");
    let output = event_timeout(
        "required agent-data lane rejects missing rigs",
        tokio::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "real_daemon::two_real_daemons_move_and_move_back_through_the_attested_door",
                "--nocapture",
            ])
            .env("BROCA_STATE_ROOT", missing.join("state"))
            .env("BROCA_REQUIRE_SUBC", "1")
            .env("SUBC_CORE_BIN", missing.join("no-daemon"))
            .env("FAKE_AFT_STUB_BIN", missing.join("no-fake"))
            .kill_on_drop(true)
            .output(),
        || format!("missing-rig fixture {}", missing.display()),
    )
    .await
    .expect("required-lane self-test deadline")
    .unwrap();
    let text = format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(
        !output.status.success(),
        "missing required rigs silently passed: {text}"
    );
    assert!(
        text.contains("real agent-data lane requires ck-subc and fake-aft-stub"),
        "{text}"
    );
}

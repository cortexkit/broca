//! The real daemon spawns the real broca, and broca proves it is broca to the daemon by exactly one
//! of the two means the daemon hands it: its registration channel, or its launch nonce.
//!
//! The daemon starts a module with both: a private socket already connected to it
//! (`SUBC_REGISTRATION_FD`), and a launch nonce, as an inherited pipe (`SUBC_LAUNCH_NONCE_FD`) and
//! as the environment copy `SUBC_LAUNCH_NONCE`. Each test runs broca through a wrapper that removes
//! all but one of them before exec'ing broca:
//!
//! - Only the registration channel: broca says HELLO on the channel with no nonce, and each other
//!   connection it opens presents a claim minted over the channel.
//! - Only the nonce pipe: broca dials the connection file, its HELLO echoes the nonce, and its
//!   route opens present it.
//!
//! Then, in both:
//!
//! - HELLO: broca is configured `reserved`, so the daemon registers it only from its channel or
//!   with the nonce it spawned it with. Broca becoming live is that check passing.
//! - Route open: broca opens a route to the tool module after HELLO, when a run's model calls a
//!   tool (a stand-in model answers the first request with one call to `read`). The daemon
//!   attests the route as `reserved:broca` only if the connection is claim-bound to broca's spawn
//!   or the route open presents the nonce, and relays that principal to the tool module, whose
//!   stub records it. Anything else arrives as `direct`.
//!
//! UNIX ONLY: the daemon passes descriptors on macOS and Linux; on Windows both are named pipes,
//! which this wrapper can't remove.
#![cfg(unix)]

use std::path::{Path, PathBuf};
use std::time::Duration;

use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::process::Child;
use tokio::time::{sleep, Instant};

/// The stand-in model's first answer: one call to the tool module's `read`, so the run opens a
/// route to it.
const READ_CALL_SSE: &str = concat!(
    "data: {\"id\":\"chatcmpl-read\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\"}}]}\n\n",
    "data: {\"id\":\"chatcmpl-read\",\"choices\":[{\"index\":0,\"delta\":{\"tool_calls\":[{\"index\":0,\"id\":\"call_read\",\"type\":\"function\",\"function\":{\"name\":\"read\",\"arguments\":\"{}\"}}]}}]}\n\n",
    "data: {\"id\":\"chatcmpl-read\",\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"tool_calls\"}]}\n\n",
    "data: [DONE]\n\n",
);

/// Every later answer: plain text, which ends the run.
const TEXT_SSE: &str = concat!(
    "data: {\"id\":\"chatcmpl-done\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":\"done\"}}]}\n\n",
    "data: {\"id\":\"chatcmpl-done\",\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}\n\n",
    "data: [DONE]\n\n",
);

/// Serves the OpenAI-compatible endpoint broca's base URL override points every run at:
/// [`READ_CALL_SSE`] to the first request, [`TEXT_SSE`] to later ones. Returns its URL.
async fn serve_model() -> String {
    let listener = tokio::net::TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))
        .await
        .expect("bind the model server");
    let url = format!("http://{}", listener.local_addr().unwrap());
    let answered = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let answered = std::sync::Arc::clone(&answered);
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
                let sse = if answered.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 0 {
                    READ_CALL_SSE
                } else {
                    TEXT_SSE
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

/// A sibling-checkout subc binary, env-overridable, matching the other rigs here.
fn sibling_bin(name: &str, env_key: &str) -> PathBuf {
    broca_test_support::subc_bin(name, env_key)
}

/// A skipped test reports `ok` and would say nothing about the property it exists for.
/// `scripts/rust-test-gate.sh` exports `BROCA_REQUIRE_SUBC`, so in a gated run a missing daemon
/// is a failure that names itself; a bare local run may still skip, out loud.
fn require_subc() -> bool {
    std::env::var_os("BROCA_REQUIRE_SUBC").is_some()
}

/// Which of the daemon's means of proving broca's identity the wrapper leaves broca.
#[derive(Clone, Copy)]
enum Kept {
    /// The registration channel; both nonce copies are removed.
    RegistrationChannel,
    /// The nonce pipe; the channel and the nonce's environment copy are removed.
    NoncePipe,
}

impl Kept {
    /// The variable naming the descriptor broca keeps, which the wrapper records.
    fn variable(self) -> &'static str {
        match self {
            Self::RegistrationChannel => "SUBC_REGISTRATION_FD",
            Self::NoncePipe => "SUBC_LAUNCH_NONCE_FD",
        }
    }

    /// The `env -u` arguments that remove the rest. The removed descriptors stay open in broca,
    /// unnamed, so nothing reads them.
    fn removed(self) -> &'static str {
        match self {
            Self::RegistrationChannel => "-u SUBC_LAUNCH_NONCE -u SUBC_LAUNCH_NONCE_FD",
            Self::NoncePipe => "-u SUBC_LAUNCH_NONCE -u SUBC_REGISTRATION_FD",
        }
    }
}

struct Rig {
    child: Child,
    dir: PathBuf,
    connection_file: PathBuf,
    aft_events: PathBuf,
    fd_record: PathBuf,
}

impl Drop for Rig {
    fn drop(&mut self) {
        broca_test_support::kill_and_reap_tree(&mut self.child);
        broca_test_support::dump_rig_process_logs_on_failure(&self.dir, "daemon");
        broca_test_support::remove_rig_dir(&self.dir);
    }
}

impl Rig {
    async fn start(kept: Kept) -> Option<Self> {
        let subc_core = sibling_bin("ck-subc", "SUBC_CORE_BIN");
        let fake_aft = sibling_bin("fake-aft-stub", "FAKE_AFT_STUB_BIN");
        for bin in [&subc_core, &fake_aft] {
            if !bin.exists() {
                assert!(
                    !require_subc(),
                    "launch_nonce_e2e: {bin:?} is missing, but this run is REQUIRED by \
                     BROCA_REQUIRE_SUBC"
                );
                println!(
                    "SKIP launch_nonce_e2e: {bin:?} is missing. This reports `ok` -- set \
                     BROCA_REQUIRE_SUBC=1 to make it a failure instead."
                );
                return None;
            }
        }
        let subc_core =
            broca_test_support::ckdev_binary(&subc_core, broca_test_support::scratch_root());

        // This test's own client must connect as a plain key holder. A test process running
        // under a daemon inherits that daemon's module id, and presenting it to this rig's
        // daemon would be refused; without a module id no identity is presented at all.
        std::env::remove_var("SUBC_MODULE_ID");

        let dir = broca_test_support::scratch_root().join(format!(
            "broca-launch-nonce-e2e-{}-{}",
            kept.variable(),
            std::process::id()
        ));
        broca_test_support::remove_rig_dir(&dir);
        let config_home = dir.join("config");
        let runtime_dir = dir.join("runtime");
        // Pinned under the rig: the daemon derives its module log capture directory and the
        // module derives its own log directory from the data home, and neither may land in the
        // operator's real one.
        let data_home = runtime_dir.join("data-home");
        let config_path = config_home.join("cortexkit").join("subc.jsonc");
        std::fs::create_dir_all(config_path.parent().unwrap()).expect("create subc config dir");
        std::fs::create_dir_all(&runtime_dir).expect("create runtime dir");
        broca_test_support::save_verified_model_list(
            &data_home,
            &data_home.join("cortexkit/broca"),
        );

        // The wrapper records what the daemon named as the kept descriptor, so a daemon that
        // stopped passing it fails this test by name instead of leaving broca with no means at
        // all, then removes the others and becomes broca. The descriptor survives both execs: the
        // daemon cleared its close-on-exec flag, and neither the shell nor `env` closes it.
        let wrapper = dir.join("broca-keeping-one.sh");
        std::fs::write(
            &wrapper,
            format!(
                "#!/bin/sh\n\
                 printf '%s' \"${{{variable}:-}}\" > \"$CK_TEST_FD_RECORD\"\n\
                 exec env {removed} \"$CK_REAL_BROCA_BIN\" \"$@\"\n",
                variable = kept.variable(),
                removed = kept.removed(),
            ),
        )
        .expect("write the broca wrapper");
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&wrapper, std::fs::Permissions::from_mode(0o700))
                .expect("make the broca wrapper executable");
        }

        let aft_events = dir.join("aft-events.jsonl");
        let model_url = serve_model().await;
        let fd_record = dir.join("broca-launch-nonce-fd.txt");
        let module_bin = broca_test_support::ckdev_binary(
            env!("CARGO_BIN_EXE_ck-broca"),
            broca_test_support::scratch_root(),
        );
        let broca_config = config_home.join("cortexkit").join("broca.jsonc");
        std::fs::write(
            &broca_config,
            serde_json::to_vec(&super::stored_log::plain_storage()).unwrap(),
        )
        .expect("write broca config");
        let broca_config = broca_config.display().to_string();
        let config = serde_json::json!({
            "version": 1,
            "modules": {
                "broca": {
                    "program": wrapper,
                    "args": [],
                    // Reserved: the daemon registers this id only for a HELLO on the channel it
                    // spawned the process with, or one that echoes the nonce it gave it.
                    "reserved": true,
                    "env": {
                        "CK_REAL_BROCA_BIN": module_bin,
                        "CK_TEST_FD_RECORD": fd_record,
                        // A base_url override puts every run on the AuthMode::None path, so the
                        // rig needs no vault. The stand-in model there calls the tool module's
                        // `read`, which opens the route this test watches.
                        "BROCA_PROVIDER_BASE_URL": model_url,
                        "BROCA_TOOL_MODULE": "aft",
                        // No deployment-key vault here either: sessions are stored plain.
                        "BROCA_CONFIG_PATH": broca_config,
                    },
                    "enabled": true
                },
                "aft": {
                    "program": fake_aft,
                    "args": [],
                    "env": {
                        "FAKE_AFT_MODULE_ID": "aft",
                        "FAKE_AFT_TOOLS": "read",
                        "FAKE_AFT_EVENTS_PATH": aft_events,
                    },
                    "enabled": true
                }
            }
        });
        std::fs::write(&config_path, serde_json::to_vec_pretty(&config).unwrap())
            .expect("write subc config");

        let connection_file = runtime_dir.join("subc-connection.json");
        let child = broca_test_support::retry_executable_file_busy(|| {
            broca_test_support::tokio_rig_command(&subc_core, &dir, "daemon")?
                .env("XDG_CONFIG_HOME", &config_home)
                .env("XDG_RUNTIME_DIR", &runtime_dir)
                .env("XDG_DATA_HOME", &data_home)
                // broca's state root defaults to the data home pinned above; an inherited
                // BROCA_STATE_ROOT would override it and put this rig's session log in the
                // operator's state.
                .env_remove("BROCA_STATE_ROOT")
                .env("SUBC_PORT", "0")
                .env_remove("SUBC_LAUNCH_NONCE")
                .env_remove("SUBC_LAUNCH_NONCE_FD")
                .env_remove("SUBC_MODULE_ID")
                .kill_on_drop(true)
                .spawn()
        })
        .expect("spawn subc-core");
        let mut rig = Self {
            child,
            dir,
            connection_file,
            aft_events,
            fd_record,
        };
        broca_test_support::wait_for_daemon_ready(
            &mut rig.child,
            &rig.connection_file,
            &rig.dir,
            &runtime_dir.join("data-home"),
            broca_subc::SubcConnection::connect,
        )
        .await;
        Some(rig)
    }

    /// Whether broca registered: its management surface accepts a route within the deadline.
    async fn broca_is_live(&self) -> bool {
        let probe = broca_protocol::BindIdentity::new(&self.dir, "probe", "launch-nonce");
        let deadline = Instant::now() + Duration::from_secs(20);
        while Instant::now() < deadline {
            if let Ok(conn) = broca_subc::SubcConnection::connect(&self.connection_file).await {
                if conn.route_open_management("broca", &probe).await.is_ok() {
                    return true;
                }
            }
            sleep(Duration::from_millis(50)).await;
        }
        false
    }
}

/// Every route.bind the tool stub recorded.
fn attach_events(path: &Path) -> Vec<serde_json::Value> {
    std::fs::read_to_string(path)
        .unwrap_or_default()
        .lines()
        .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
        .filter(|event| event["kind"] == "attach")
        .collect()
}

/// WITH ONLY THE REGISTRATION CHANNEL, THE DAEMON ACCEPTS BROCA'S HELLO AND ATTESTS ITS LATER TOOL
/// ROUTE, ON A CLAIM-BOUND CONNECTION, AS `reserved:broca`.
#[tokio::test(flavor = "multi_thread")]
async fn with_only_the_registration_channel_hello_registers_and_a_later_route_is_attested_as_broca()
{
    registers_and_attests_a_later_route(Kept::RegistrationChannel).await;
}

/// WITH ONLY THE NONCE DESCRIPTOR, THE DAEMON ACCEPTS BROCA'S HELLO AND ATTESTS ITS LATER TOOL
/// ROUTE AS `reserved:broca`.
#[tokio::test(flavor = "multi_thread")]
async fn with_only_the_descriptor_hello_registers_and_a_later_route_is_attested_as_broca() {
    registers_and_attests_a_later_route(Kept::NoncePipe).await;
}

async fn registers_and_attests_a_later_route(kept: Kept) {
    let Some(rig) = Rig::start(kept).await else {
        return;
    };
    let live = rig.broca_is_live().await;
    let named = std::fs::read_to_string(&rig.fd_record).unwrap_or_default();
    assert!(
        !named.is_empty(),
        "the daemon named no {} for broca, so this rig tests nothing: broca had no way to prove \
         who it is",
        kept.variable()
    );
    assert!(
        live,
        "broca never registered. It is reserved, so the daemon refuses a HELLO that comes \
         neither on its channel nor with its nonce; broca kept only {} {named}",
        kept.variable()
    );

    // A tool-bearing send makes broca open its tool route (a detached warm bind), after HELLO.
    use broca_module_serve::client::{SendOutcome, SendSpec, SessionClient};
    let identity = broca_protocol::BindIdentity::new(&rig.dir, "probe", "tool-route");
    let conn = broca_subc::SubcConnection::connect(&rig.connection_file)
        .await
        .expect("connect to the rig daemon");
    let client = SessionClient::bind_with_timeout(conn, "broca", identity, Duration::from_secs(20))
        .await
        .unwrap_or_else(|error| {
            let data_home = rig.dir.join("runtime/data-home/cortexkit");
            eprintln!(
                "{}",
                super::session_client::rig_log_diagnostics(&data_home, &data_home.join("broca"))
            );
            panic!("bind broca's management surface: {error:?}");
        });
    let tool = serde_json::from_value(serde_json::json!({
        "name": "read",
        "description": "Read a file from disk",
        "input_schema": {"type": "object", "properties": {}}
    }))
    .expect("tool schema");
    let outcome = super::session_client::send(
        &client,
        SendSpec {
            prompt: "hi",
            system: None,
            provider: "mock",
            model: "mock-model",
            variant: None,
            service_tier: None,
            tools: Some(vec![tool]),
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
    assert!(
        matches!(outcome, Ok(SendOutcome::Active { .. })),
        "the tool-bearing send was not admitted: {outcome:?}"
    );

    let attaches =
        broca_test_support::wait_until("tool route attach after admitted send", || async {
            let attaches = attach_events(&rig.aft_events);
            if !attaches.is_empty() {
                Ok(attaches)
            } else {
                Err(format!(
                    "attach_events=0, path={}",
                    rig.aft_events.display()
                ))
            }
        })
        .await;
    assert!(
        !attaches.is_empty(),
        "broca opened no route to the tool module after HELLO"
    );
    for attach in &attaches {
        assert_eq!(
            attach["principal"],
            serde_json::json!({"kind": "reserved", "module_id": "broca"}),
            "the daemon attests a route as reserved:broca only on a connection bound to broca's \
             spawn by a claim, or when the route open presents the nonce broca was spawned with; \
             this one was neither: {attach}"
        );
    }
}

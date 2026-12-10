//! Admission budgets and deadline evidence for clients of a real daemon.

pub use broca_test_support::rig_log_diagnostics;
use std::future::{ready, Future};
use std::path::Path;
use std::process::Stdio;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::process::{Child, Command};

use super::send_reply::SEND_REPLY_DEADLINE;

pub const CLIENT_DEADLINE: Duration = Duration::from_secs(120);

pub async fn send(
    client: &broca_module_serve::SessionClient,
    spec: broca_module_serve::client::SendSpec<'_>,
) -> Result<broca_module_serve::client::SendOutcome, broca_subc::ConnError> {
    client.send_with_deadline(spec, SEND_REPLY_DEADLINE).await
}

pub fn client_args<'a>(command: &'a mut Command, args: &[&str]) -> &'a mut Command {
    if let [verb @ ("run" | "send"), rest @ ..] = args {
        command.arg(verb);
        if !rest.contains(&"--send-timeout-secs") {
            command.args([
                "--send-timeout-secs",
                &SEND_REPLY_DEADLINE.as_secs().to_string(),
            ]);
        }
        command.args(rest)
    } else {
        command.args(args)
    }
}

pub struct ClientRun {
    pub lines: Vec<String>,
    pub exit_code: i32,
}

pub async fn run_with_deadline(
    command: &mut Command,
    deadline: Duration,
    observe: impl Fn(&str),
    rig_diagnostics: impl Fn() -> String,
) -> Result<ClientRun, String> {
    run_with_deadline_after(command, deadline, ready(()), observe, rig_diagnostics).await
}

pub async fn run_with_deadline_after(
    command: &mut Command,
    deadline: Duration,
    start_deadline: impl Future<Output = ()>,
    observe: impl Fn(&str),
    rig_diagnostics: impl Fn() -> String,
) -> Result<ClientRun, String> {
    let mut child = command
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .expect("spawn broca-session");
    let stdout = child.stdout.take().expect("broca-session stdout");
    let stderr = child.stderr.take().expect("broca-session stderr");
    let captured_stderr = Arc::new(Mutex::new(Vec::new()));
    let stderr_lines = Arc::clone(&captured_stderr);
    let mut stderr_task = tokio::spawn(async move {
        let mut lines = BufReader::new(stderr).lines();
        while let Ok(Some(line)) = lines.next_line().await {
            eprintln!("[broca-session stderr] {line}");
            stderr_lines.lock().unwrap().push(line);
        }
    });
    let mut lines = Vec::new();
    let completed = {
        let finish = async {
            let mut stdout_lines = BufReader::new(stdout).lines();
            while let Ok(Some(line)) = stdout_lines.next_line().await {
                observe(&line);
                eprintln!("[broca-session] {line}");
                lines.push(line);
            }
            let status = child.wait().await.expect("wait for broca-session");
            (&mut stderr_task).await.expect("read broca-session stderr");
            status
        };
        tokio::pin!(finish);
        // Drain client output while waiting for the event that starts the deadline.
        tokio::select! {
            biased;
            status = &mut finish => Some(status),
            () = start_deadline => tokio::time::timeout(deadline, finish).await.ok(),
        }
    };

    match completed {
        Some(status) => {
            lines.extend(captured_stderr.lock().unwrap().iter().cloned());
            Ok(ClientRun {
                lines,
                exit_code: status.code().unwrap_or(-1),
            })
        }
        None => {
            let mut diagnostics =
                format!("=== broca-session deadline diagnostics ({deadline:?}) ===\n");
            append_process_status(&mut diagnostics, "broca-session", &mut child);
            diagnostics.push_str(&format!("--- client stdout ---\n{}\n", lines.join("\n")));
            diagnostics.push_str(&format!(
                "--- client stderr ---\n{}\n",
                captured_stderr.lock().unwrap().join("\n")
            ));
            diagnostics.push_str(&rig_diagnostics());
            // Emit evidence before cleanup: killing the client closes its subscription.
            eprintln!("{diagnostics}");
            let _ = child.kill().await;
            let cleanup = match child.wait().await {
                Ok(status) => format!("reaped broca-session after deadline: {status}"),
                Err(error) => format!("failed to reap broca-session after deadline: {error}"),
            };
            stderr_task.abort();
            let _ = stderr_task.await;
            eprintln!("{cleanup}");
            Err(format!("{diagnostics}\n{cleanup}"))
        }
    }
}

pub fn daemon_diagnostics(rig_dir: &Path, session: &str, daemon: &mut Child) -> String {
    let mut output = String::new();
    append_process_status(&mut output, "subc-core daemon", daemon);
    output.push_str(&rig_diagnostics(
        &rig_dir.join("runtime/data-home/cortexkit"),
        &rig_dir.join("runtime/broca-state"),
        session,
    ));
    output
}

/// The log tails, watchdog stall files and stored sessions of one rig whose directories are not
/// under the `runtime/` layout [`daemon_diagnostics`] assumes, so the caller passes the paths.
/// `data_home` is the `cortexkit` directory under the daemon's `XDG_DATA_HOME`; `state_root`
/// is broca's `BROCA_STATE_ROOT`. `session` names the session the failure is about.
pub fn rig_diagnostics(data_home: &Path, state_root: &Path, session: &str) -> String {
    let mut output = rig_log_diagnostics(data_home, state_root);
    output.push_str(&format!("--- failing session: {session} ---\n"));
    output
}

/// The daemon's supervisor record of `module_id`, asked over a fresh control connection.
///
/// A module the daemon reports as `failed` may have left no log of its own: a process that
/// never started writes neither its stderr capture nor its structured log. The supervisor's
/// list entry (spawn generation, last exit, restart budget), retained stderr and terminal
/// history are then the only account of why, and they are gone once the rig is torn down.
pub async fn supervisor_diagnostics(connection_file: &Path, module_id: &str) -> String {
    let report = match broca_subc::SubcConnection::connect(connection_file).await {
        Ok(conn) => conn.supervisor_module_report(module_id).await,
        Err(error) => serde_json::Value::String(format!("connect to the daemon: {error}")),
    };
    format!(
        "--- daemon supervisor record: {module_id} ---\n{}\n",
        serde_json::to_string_pretty(&report).unwrap_or_else(|error| error.to_string())
    )
}

pub fn append_process_status(output: &mut String, name: &str, child: &mut Child) {
    match child.try_wait() {
        Ok(Some(status)) => output.push_str(&format!("{name} process status: exited {status}\n")),
        Ok(None) => output.push_str(&format!(
            "{name} process status: running (pid={:?})\n",
            child.id()
        )),
        Err(error) => output.push_str(&format!("{name} process status: unavailable ({error})\n")),
    }
}

mod tests {
    use super::*;
    use broca_module_serve::client::{SendOutcome, SendSpec, SessionClient};
    use serde_json::{json, Value};
    use subc_control::{ClientControlRequest, ClientControlResponse};
    use subc_protocol::FrameType;
    use tokio::sync::Notify;

    #[test]
    fn rig_cli_only_supplies_a_default_for_admission_commands() {
        let args = |input: &[&str]| {
            let mut command = Command::new("broca-session");
            client_args(&mut command, input);
            command
                .as_std()
                .get_args()
                .map(|arg| arg.to_str().unwrap().to_owned())
                .collect::<Vec<_>>()
        };
        assert_eq!(
            args(&["run", "--prompt", "hello"]),
            ["run", "--send-timeout-secs", "60", "--prompt", "hello"]
        );
        assert_eq!(
            args(&["send", "--send-timeout-secs", "10"]),
            ["send", "--send-timeout-secs", "10"]
        );
        assert_eq!(
            args(&["subscribe", "--from", "start"]),
            ["subscribe", "--from", "start"]
        );
    }

    #[tokio::test]
    async fn rig_send_accepts_an_admission_reply_after_ten_seconds() {
        let project = broca_test_support::scratch_root().join("slow-admission-reply");
        std::fs::create_dir(&project).unwrap();
        let connection_file = project.join("connection.json");
        let received = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let daemon = crate::ungated_daemon::spawn_with_requests(&connection_file, {
            let received = Arc::clone(&received);
            let release = Arc::clone(&release);
            move |channel, body| {
                let received = Arc::clone(&received);
                let release = Arc::clone(&release);
                async move {
                    let reply = if channel == 0 {
                        assert!(matches!(
                            serde_json::from_slice::<ClientControlRequest>(&body).unwrap(),
                            ClientControlRequest::RouteOpen { .. }
                        ));
                        serde_json::to_vec(&ClientControlResponse::RouteOpen {
                            route_channel: 7,
                            route_epoch: 1,
                            request_window: None,
                            watch_window: None,
                        })
                        .unwrap()
                    } else {
                        let request: Value = serde_json::from_slice(&body).unwrap();
                        assert_eq!(request["method"], "session.send");
                        received.notify_one();
                        release.notified().await;
                        serde_json::to_vec(&json!({"result":{"state":"active","run_id":"late"}}))
                            .unwrap()
                    };
                    (FrameType::Response, reply)
                }
            }
        })
        .await;
        let conn = broca_subc::SubcConnection::connect(&connection_file)
            .await
            .expect("connect to the stand-in daemon");
        let client = SessionClient::bind(
            conn,
            "broca",
            broca_protocol::BindIdentity::new(&project, "test", "first-send"),
        )
        .await
        .expect("bind management route");
        let send = super::send(
            &client,
            SendSpec {
                prompt: "hello",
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
        );
        tokio::pin!(send);
        tokio::select! {
            outcome = &mut send => panic!("send finished before the stand-in held it: {outcome:?}"),
            observed = tokio::time::timeout(SEND_REPLY_DEADLINE, received.notified()) => {
                observed.expect("the stand-in received session.send");
            }
        }

        // The socket work uses real time. Advance only while the stand-in has the request
        // and cannot answer, so the test isolates the client's reply timer.
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(11)).await;
        let pending = futures::poll!(&mut send);
        tokio::time::resume();
        assert!(
            pending.is_pending(),
            "send finished before release: {pending:?}"
        );
        release.notify_one();

        let outcome = send.await.expect("admission reply after eleven seconds");
        assert!(matches!(outcome, SendOutcome::Active { run_id } if run_id == "late"));
        daemon.abort();
        broca_test_support::remove_rig_dir(project);
    }
}
